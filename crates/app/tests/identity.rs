//! The identity file and the keychain its secrets go to.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fongo_sync_app::{
    BoxError, CredentialStore, IDENTITY_FILE, Identity, IdentityError, IdentityFile,
    KEYCHAIN_LEFT_FILE, KEYCHAIN_LOCK_FILE, Keychain, KeychainError, MemoryKeychain,
    NEXT_IDENTITY_FILE, Purpose, Registration, SYNC_LOCK_FILE, SyncLock,
};
use fongo_sync_client::Credentials;
use zeroize::Zeroizing;

const SERVER: &str = "https://sync.example.org";

fn dir(name: &str) -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("identity-{name}-{}-{call}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn identity() -> Identity {
    Identity::new(
        Credentials::for_new_library().unwrap(),
        SERVER,
        Purpose::Create,
    )
}

fn same(a: &Identity, b: &Identity) {
    assert_eq!(*a.credentials.to_bytes(), *b.credentials.to_bytes());
    assert_eq!(
        (&a.server, a.purpose, a.registration, a.create_sent),
        (&b.server, b.purpose, b.registration, b.create_sent)
    );
}

fn file(dir: &Path) -> Vec<u8> {
    std::fs::read(dir.join(IDENTITY_FILE)).unwrap()
}

/// Whether `bytes` hold the credentials' secret part: their bytes, or the device's signing key.
fn holds_secret(bytes: &[u8], identity: &Identity) -> bool {
    let key = identity.credentials.device().to_bytes();
    bytes.windows(key.len()).any(|w| w == key)
}

fn kind(error: &BoxError) -> &IdentityError {
    error
        .downcast_ref::<IdentityError>()
        .expect("an identity error")
}

fn keychain() -> Arc<MemoryKeychain> {
    Arc::new(MemoryKeychain::new())
}

/// The files in `dir`, but the keychain's lock file, which holds nothing.
fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|name| name != KEYCHAIN_LOCK_FILE)
        .collect();
    names.sort();
    names
}

/// Waits until `done` holds, for up to five seconds.
async fn eventually(what: &str, done: impl Fn() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

/// A keychain over a memory one whose calls can be slowed, refused, or answered with another
/// secret on read, and which runs `on_set` after each write it takes.
#[derive(Default)]
struct Unsteady {
    inner: MemoryKeychain,
    delay: Mutex<Option<Duration>>,
    locked: AtomicBool,
    wrong_read: AtomicBool,
    on_set: Mutex<Option<Box<dyn Fn() + Send>>>,
}

impl Unsteady {
    fn slow(&self, delay: Option<Duration>) {
        *self.delay.lock().unwrap() = delay;
    }

    fn call(&self) -> Result<(), KeychainError> {
        let delay = *self.delay.lock().unwrap();
        if let Some(delay) = delay {
            std::thread::sleep(delay);
        }
        if self.locked.load(Ordering::SeqCst) {
            return Err(KeychainError::Failed);
        }
        Ok(())
    }
}

impl Keychain for Unsteady {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
        self.call()?;
        if self.wrong_read.load(Ordering::SeqCst) {
            return Ok(Some(Zeroizing::new(b"something else".to_vec())));
        }
        self.inner.get(name)
    }

    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
        self.call()?;
        self.inner.set(name, secret)?;
        if let Some(on_set) = &*self.on_set.lock().unwrap() {
            on_set();
        }
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeychainError> {
        self.call()?;
        self.inner.delete(name)
    }
}

/// Without a keychain the identity round-trips through its file, which holds the secrets and
/// which only its owner can read.
#[tokio::test]
async fn an_identity_round_trips_through_its_file() {
    let d = dir("file");
    let store = IdentityFile::new(&d);
    assert!(store.load().await.unwrap().is_none());
    let identity = identity();
    store.store(&identity).await.unwrap();
    same(&store.load().await.unwrap().unwrap(), &identity);
    assert!(holds_secret(&file(&d), &identity));
    assert!(file(&d).starts_with(b"FSID\x01"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(d.join(IDENTITY_FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    assert_eq!(names(&d), [IDENTITY_FILE], "no temporary file left");
}

/// With a keychain the secrets live there, under a name of the two ids, and the file holds none.
#[tokio::test]
async fn with_a_keychain_the_secrets_live_there_and_the_file_holds_none() {
    let d = dir("keychain");
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    let identity = identity();
    store.store(&identity).await.unwrap();
    assert!(!holds_secret(&file(&d), &identity));
    let credentials = &identity.credentials;
    assert_eq!(
        keychain.names(),
        [format!(
            "{}.{}",
            credentials.library_id().to_hex(),
            credentials.device_id().to_hex()
        )]
    );
    same(&store.load().await.unwrap().unwrap(), &identity);
    assert_eq!(names(&d), [IDENTITY_FILE]);

    let without = IdentityFile::new(&d);
    let error = without.load().await.unwrap_err();
    assert!(
        matches!(kind(&error), IdentityError::KeychainUnavailable),
        "{error:?}"
    );
    keychain.fail(Some(KeychainError::Failed));
    let error = store.load().await.unwrap_err();
    assert!(
        matches!(kind(&error), IdentityError::KeychainUnavailable),
        "{error:?}"
    );
}

/// A keychain that refuses or is not there leaves the secrets in the file, which reads without
/// it; once it answers, they move there.
#[tokio::test]
async fn a_keychain_that_refuses_leaves_the_secrets_in_the_file_until_it_answers() {
    for failing in [KeychainError::Failed, KeychainError::Unavailable] {
        let d = dir("refuses");
        let keychain = keychain();
        keychain.fail(Some(failing));
        let store = IdentityFile::new(&d).with_keychain(keychain.clone());
        assert!(!store.secrets_in_file().unwrap(), "nothing stored");
        let mut identity = identity();
        identity.create_sent = true;
        store.store(&identity).await.unwrap();
        assert!(holds_secret(&file(&d), &identity));
        assert!(store.secrets_in_file().unwrap());
        same(&store.load().await.unwrap().unwrap(), &identity);
        assert!(!store.move_to_keychain().await.unwrap(), "still refused");

        keychain.fail(None);
        assert!(store.move_to_keychain().await.unwrap());
        assert!(!holds_secret(&file(&d), &identity));
        assert!(!store.secrets_in_file().unwrap());
        assert_eq!(keychain.names().len(), 1);
        same(&store.load().await.unwrap().unwrap(), &identity);
        assert!(
            !store.move_to_keychain().await.unwrap(),
            "nothing left to move"
        );
        assert!(!IdentityFile::new(&d).move_to_keychain().await.unwrap());
    }
}

/// A keychain that does not answer in time counts as none.
#[tokio::test]
async fn a_keychain_that_does_not_answer_counts_as_none() {
    struct Stalled(MemoryKeychain);
    impl Keychain for Stalled {
        fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
            std::thread::sleep(Duration::from_millis(400));
            self.0.get(name)
        }
        fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
            std::thread::sleep(Duration::from_millis(400));
            self.0.set(name, secret)
        }
        fn delete(&self, name: &str) -> Result<(), KeychainError> {
            std::thread::sleep(Duration::from_millis(400));
            self.0.delete(name)
        }
    }
    let d = dir("stalled");
    let store = IdentityFile::new(&d)
        .with_keychain(Arc::new(Stalled(MemoryKeychain::new())))
        .with_keychain_wait(Duration::from_millis(50));
    let identity = identity();
    store.store(&identity).await.unwrap();
    assert!(holds_secret(&file(&d), &identity));
}

/// A keychain that does not give back what it took counts as one that refused.
#[tokio::test]
async fn a_keychain_that_does_not_give_back_what_it_took_is_not_used() {
    struct Forgetful;
    impl Keychain for Forgetful {
        fn get(&self, _: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
            Ok(None)
        }
        fn set(&self, _: &str, _: &[u8]) -> Result<(), KeychainError> {
            Ok(())
        }
        fn delete(&self, _: &str) -> Result<(), KeychainError> {
            Ok(())
        }
    }
    let d = dir("forgetful");
    let store = IdentityFile::new(&d).with_keychain(Arc::new(Forgetful));
    let identity = identity();
    store.store(&identity).await.unwrap();
    assert!(holds_secret(&file(&d), &identity));
    same(&store.load().await.unwrap().unwrap(), &identity);
}

/// A file naming a keychain item that is gone, or holds another device's secrets, reads as such,
/// and storing the identity again writes the item anew.
#[tokio::test]
async fn an_identity_whose_item_is_gone_or_another_is_unreadable() {
    let d = dir("gone");
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    let first = identity();
    store.store(&first).await.unwrap();
    let name = keychain.names().remove(0);
    let item = keychain.get(&name).unwrap().unwrap();

    let other = IdentityFile::new(dir("gone-other")).with_keychain(keychain.clone());
    let second = identity();
    other.store(&second).await.unwrap();
    let other_name = keychain.names().into_iter().find(|n| *n != name).unwrap();
    let other_item = keychain.get(&other_name).unwrap().unwrap();
    keychain.set(&name, &other_item).unwrap();
    let error = store.load().await.unwrap_err();
    assert!(
        matches!(kind(&error), IdentityError::UnreadableItem),
        "{error:?}"
    );

    keychain.set(&name, &item[..item.len() - 1]).unwrap();
    let error = store.load().await.unwrap_err();
    assert!(
        matches!(kind(&error), IdentityError::UnreadableItem),
        "{error:?}"
    );

    keychain.delete(&name).unwrap();
    let error = store.load().await.unwrap_err();
    assert!(
        matches!(kind(&error), IdentityError::UnreadableItem),
        "{error:?}"
    );
    assert!(error.to_string().contains("keychain item"), "{error}");

    keychain.set(&name, &other_item).unwrap();
    store.store(&first).await.unwrap();
    same(&store.load().await.unwrap().unwrap(), &first);
    assert!(!store.secrets_in_file().unwrap());
}

/// A file this build did not write is unreadable, one of a later format is newer, and neither
/// is shown.
#[tokio::test]
async fn a_file_this_version_did_not_write_is_unreadable_or_newer() {
    let d = dir("foreign");
    let store = IdentityFile::new(&d);
    let identity = identity();
    store.store(&identity).await.unwrap();
    let written = file(&d);

    let unreadable = [
        Vec::new(),
        b"FSID".to_vec(),
        written[..written.len() - 1].to_vec(),
        [&written[..], &b"!"[..]].concat(),
        [&b"XXXX"[..], &written[4..]].concat(),
        [&written[..5], &[3][..], &written[6..]].concat(),
        [&written[..6], &[3][..], &written[7..]].concat(),
        [&written[..7], &[2][..], &written[8..]].concat(),
        [&written[..5], &[0][..], &written[6..]].concat(),
        [&b"FSID\x00"[..], &written[5..]].concat(),
    ];
    for bytes in unreadable {
        std::fs::write(d.join(IDENTITY_FILE), &bytes).unwrap();
        let error = store.load().await.unwrap_err();
        assert!(
            matches!(kind(&error), IdentityError::Unreadable),
            "{bytes:?}: {error:?}"
        );
        assert!(!format!("{error} {error:?}").contains(SERVER));
    }

    let mut tampered = written.clone();
    let device = 8 + 2 + SERVER.len() + 16;
    tampered[device] ^= 1;
    std::fs::write(d.join(IDENTITY_FILE), &tampered).unwrap();
    let error = store.load().await.unwrap_err();
    assert!(
        matches!(kind(&error), IdentityError::Unreadable),
        "ids that are not the credentials'"
    );

    std::fs::write(
        d.join(IDENTITY_FILE),
        [&b"FSID\x02"[..], &written[5..]].concat(),
    )
    .unwrap();
    let error = store.load().await.unwrap_err();
    assert!(matches!(kind(&error), IdentityError::Newer), "{error:?}");

    let other = IdentityFile::new(&d).with_magic(*b"MDMC", *b"MDMK");
    std::fs::write(d.join(IDENTITY_FILE), &written).unwrap();
    let error = other.load().await.unwrap_err();
    assert!(
        matches!(kind(&error), IdentityError::Unreadable),
        "another application's"
    );
    other.store(&identity).await.unwrap();
    assert!(file(&d).starts_with(b"MDMC\x01"));
    same(&other.load().await.unwrap().unwrap(), &identity);

    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    store.store(&identity).await.unwrap();
    let naming = file(&d);
    std::fs::write(d.join(IDENTITY_FILE), [&naming[..], &b"!"[..]].concat()).unwrap();
    let error = store.load().await.unwrap_err();
    assert!(
        matches!(kind(&error), IdentityError::Unreadable),
        "more after the ids"
    );
    let name = keychain.names().remove(0);
    let item = keychain.get(&name).unwrap().unwrap();
    for wrong in [
        [&b"FSIX"[..], &item[4..]].concat(),
        [&item[..4], &[2][..], &item[5..]].concat(),
    ] {
        std::fs::write(d.join(IDENTITY_FILE), &naming).unwrap();
        keychain.set(&name, &wrong).unwrap();
        let error = store.load().await.unwrap_err();
        assert!(
            matches!(kind(&error), IdentityError::UnreadableItem),
            "{wrong:?}"
        );
    }
}

/// Removing takes the keychain item, the file and any temporary file a stopped write left; a
/// keychain that cannot be asked keeps its item, and the file goes all the same.
#[tokio::test]
async fn removing_takes_the_item_the_file_and_what_a_stopped_write_left() {
    let d = dir("remove");
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    store.remove().await.unwrap();
    store.store(&identity()).await.unwrap();
    std::fs::write(d.join(".identity.1.0"), b"a stopped write").unwrap();
    store.remove().await.unwrap();
    assert!(keychain.names().is_empty());
    assert!(names(&d).is_empty());
    assert!(store.load().await.unwrap().is_none());

    store.store(&identity()).await.unwrap();
    assert!(!store.keychain_items_left().unwrap());
    keychain.fail(Some(KeychainError::Unavailable));
    store.remove().await.unwrap();
    assert!(store.load().await.unwrap().is_none());
    assert_eq!(
        keychain.names().len(),
        1,
        "kept by the keychain that could not be asked"
    );
    assert!(store.keychain_items_left().unwrap());
    assert!(!store.remove_keychain_items_left().await.unwrap());
    keychain.fail(None);
    assert!(store.remove_keychain_items_left().await.unwrap());
    assert!(keychain.names().is_empty());
    assert!(!store.keychain_items_left().unwrap());
    assert!(!d.join(KEYCHAIN_LEFT_FILE).exists());
}

/// A temporary file a write left long ago goes at the next write; a recent one, which may be
/// another write's under way, stays.
#[tokio::test]
async fn a_temporary_left_long_ago_goes_at_the_next_write() {
    let d = dir("temporary");
    let old = d.join(".identity.1.0");
    let recent = d.join(".identity.1.1");
    std::fs::write(&old, b"secret").unwrap();
    std::fs::write(&recent, b"secret").unwrap();
    let long_ago = std::time::SystemTime::now() - Duration::from_secs(3600);
    std::fs::File::options()
        .write(true)
        .open(&old)
        .unwrap()
        .set_modified(long_ago)
        .unwrap();
    IdentityFile::new(&d).store(&identity()).await.unwrap();
    assert!(!old.exists());
    assert!(recent.exists());
}

/// Storing another identity removes the keychain item the file named before. Storing the same
/// identity with its secrets in the file keeps its item, as another process may be moving them
/// into the keychain, until the identity goes.
#[tokio::test]
async fn an_item_the_file_no_longer_names_is_removed() {
    let d = dir("replaced");
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    store.store(&identity()).await.unwrap();
    let first = keychain.names();
    let second = identity();
    store.store(&second).await.unwrap();
    let names = keychain.names();
    assert_eq!(names.len(), 1);
    assert_ne!(names, first);

    struct SetFails(Arc<MemoryKeychain>);
    impl Keychain for SetFails {
        fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
            self.0.get(name)
        }
        fn set(&self, _: &str, _: &[u8]) -> Result<(), KeychainError> {
            Err(KeychainError::Failed)
        }
        fn delete(&self, name: &str) -> Result<(), KeychainError> {
            self.0.delete(name)
        }
    }
    let refusing = IdentityFile::new(&d).with_keychain(Arc::new(SetFails(keychain.clone())));
    refusing.store(&second).await.unwrap();
    assert!(holds_secret(&file(&d), &second));
    assert_eq!(keychain.names(), [item_of(&second)]);
    assert!(!refusing.keychain_items_left().unwrap());
    same(&store.load().await.unwrap().unwrap(), &second);
    refusing.remove().await.unwrap();
    assert!(keychain.names().is_empty());
}

/// An item the keychain took after the store stopped waiting for it, a store's or a move's, is
/// kept while its identity stays with the secrets in the file, as another process may be moving
/// them into the keychain, and stays listed through a write the keychain refuses; it is deleted
/// once the identity is removed or replaced.
#[tokio::test]
async fn an_item_the_keychain_took_late_is_deleted_once_its_identity_goes() {
    let (identity, other) = (identity(), identity());
    for moving in [false, true] {
        for removed in [false, true] {
            let d = dir("late");
            if moving {
                IdentityFile::new(&d).store(&identity).await.unwrap();
            }
            let keychain = Arc::new(Unsteady::default());
            keychain.slow(Some(Duration::from_millis(300)));
            let store = IdentityFile::new(&d)
                .with_keychain(keychain.clone())
                .with_keychain_wait(Duration::from_millis(50));
            if moving {
                assert!(!store.move_to_keychain().await.unwrap());
            } else {
                store.store(&identity).await.unwrap();
            }
            assert!(store.secrets_in_file().unwrap());
            eventually("the late item", || {
                keychain.inner.names() == [item_of(&identity)]
            })
            .await;
            keychain.slow(None);
            assert!(
                !store.keychain_items_left().unwrap(),
                "its identity names it"
            );
            assert!(store.remove_keychain_items_left().await.unwrap());
            let store = IdentityFile::new(&d).with_keychain(keychain.clone());
            keychain.locked.store(true, Ordering::SeqCst);
            store.store(&identity).await.unwrap();
            keychain.locked.store(false, Ordering::SeqCst);
            assert_eq!(keychain.inner.names(), [item_of(&identity)], "kept");
            same(&store.load().await.unwrap().unwrap(), &identity);
            let left = if removed {
                store.remove().await.unwrap();
                Vec::new()
            } else {
                store.store(&other).await.unwrap();
                vec![item_of(&other)]
            };
            assert_eq!(keychain.inner.names(), left, "removed: {removed}");
            assert!(!store.keychain_items_left().unwrap());
            assert!(!d.join(KEYCHAIN_LEFT_FILE).exists());
        }
    }
}

/// A keychain locked as the identity is removed keeps the item, which holds the device's
/// secrets: it is told of, and goes at the next write, here another identity's.
#[tokio::test]
async fn an_item_a_locked_keychain_kept_goes_at_the_next_write() {
    let d = dir("locked");
    let keychain = Arc::new(Unsteady::default());
    let store = IdentityFile::new(&d)
        .with_keychain(keychain.clone())
        .with_keychain_wait(Duration::from_millis(100));
    let first = identity();
    store.store(&first).await.unwrap();
    keychain.locked.store(true, Ordering::SeqCst);
    store.remove().await.unwrap();
    assert!(!d.join(IDENTITY_FILE).exists());
    let kept = keychain.inner.names();
    assert_eq!(kept.len(), 1);
    assert!(holds_secret(
        &keychain.inner.get(&kept[0]).unwrap().unwrap(),
        &first
    ));
    assert!(store.keychain_items_left().unwrap());

    keychain.locked.store(false, Ordering::SeqCst);
    let elsewhere = SyncLock::take(&d).unwrap();
    assert!(!store.remove_keychain_items_left().await.unwrap());
    assert_eq!(
        keychain.inner.names(),
        kept,
        "not while another holds the lock"
    );
    drop(elsewhere);
    let second = identity();
    store.store(&second).await.unwrap();
    assert_eq!(keychain.inner.names().len(), 1);
    assert_ne!(keychain.inner.names(), kept);
    assert!(!store.keychain_items_left().unwrap());
    store.remove().await.unwrap();
    assert!(keychain.inner.names().is_empty());
}

/// A keychain that hangs as the identity is removed: the removal returns after the wait, and
/// the item goes once the keychain answers.
#[tokio::test]
async fn an_item_a_hanging_keychain_holds_goes_once_it_answers() {
    let d = dir("hanging");
    let keychain = Arc::new(Unsteady::default());
    let store = IdentityFile::new(&d)
        .with_keychain(keychain.clone())
        .with_keychain_wait(Duration::from_millis(100));
    store.store(&identity()).await.unwrap();
    keychain.slow(Some(Duration::from_millis(300)));
    let started = std::time::Instant::now();
    store.remove().await.unwrap();
    assert!(started.elapsed() < Duration::from_millis(250));
    assert!(store.keychain_items_left().unwrap());
    eventually("the item deleted", || {
        keychain.inner.names().is_empty() && !store.keychain_items_left().unwrap()
    })
    .await;
    assert_eq!(names(&d), [SYNC_LOCK_FILE], "deleted under the lock");
}

/// A move to the keychain that fails part-way leaves the identity as it was, with its secrets in
/// the file, and an item the keychain took kept, as the identity names it, until the identity
/// goes: one not given back as written, and one whose file could not be written after. One the
/// keychain refused leaves none.
#[cfg(unix)]
#[tokio::test]
async fn a_move_to_the_keychain_that_fails_part_way_keeps_its_item_until_the_identity_goes() {
    let identity = identity();
    for case in ["read back wrong", "file not written", "refused"] {
        let d = dir("move-fails");
        IdentityFile::new(&d).store(&identity).await.unwrap();
        let keychain = Arc::new(Unsteady::default());
        let store = IdentityFile::new(&d).with_keychain(keychain.clone());
        match case {
            "read back wrong" => keychain.wrong_read.store(true, Ordering::SeqCst),
            "file not written" => {
                let read_only = d.clone();
                *keychain.on_set.lock().unwrap() = Some(Box::new(move || {
                    let mut permissions = std::fs::metadata(&read_only).unwrap().permissions();
                    permissions.set_readonly(true);
                    std::fs::set_permissions(&read_only, permissions).unwrap();
                }));
            }
            _ => keychain.locked.store(true, Ordering::SeqCst),
        }
        let moved = store.move_to_keychain().await;
        if case == "file not written" {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
            assert!(
                matches!(moved, Err(IdentityError::Io(_))),
                "{case}: {moved:?}"
            );
        } else {
            assert!(!moved.unwrap(), "{case}");
        }
        let taken = usize::from(case != "refused");
        assert_eq!(keychain.inner.names().len(), taken, "{case}");
        keychain.wrong_read.store(false, Ordering::SeqCst);
        keychain.locked.store(false, Ordering::SeqCst);
        assert!(store.secrets_in_file().unwrap(), "{case}");
        same(&store.load().await.unwrap().unwrap(), &identity);
        assert!(!store.keychain_items_left().unwrap(), "{case}");
        if case == "refused" {
            assert_eq!(
                names(&d),
                [IDENTITY_FILE, SYNC_LOCK_FILE],
                "nothing written to delete"
            );
        }
        store.remove().await.unwrap();
        assert!(keychain.inner.names().is_empty(), "{case}");
        assert!(!store.keychain_items_left().unwrap(), "{case}");
    }
}

/// A move to the keychain runs under the library's sync lock, and moves nothing while another
/// holds it, as another process storing the identity would.
#[tokio::test]
async fn a_move_to_the_keychain_waits_for_no_store_elsewhere() {
    let d = dir("move-locked");
    let mut identity = identity();
    identity.registration = Registration::Member;
    IdentityFile::new(&d).store(&identity).await.unwrap();
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    let elsewhere = SyncLock::take(&d).unwrap();
    assert!(!store.move_to_keychain().await.unwrap());
    assert!(store.secrets_in_file().unwrap());
    assert!(keychain.names().is_empty());
    drop(elsewhere);
    assert!(store.move_to_keychain().await.unwrap());
    same(&store.load().await.unwrap().unwrap(), &identity);
}

/// A keychain that is not there, as on a server, leaves nothing to delete behind a store or a
/// removal.
#[tokio::test]
async fn a_keychain_that_is_not_there_leaves_nothing_to_delete() {
    let d = dir("no-keychain");
    let keychain = keychain();
    keychain.fail(Some(KeychainError::Unavailable));
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    store.store(&identity()).await.unwrap();
    assert!(!store.keychain_items_left().unwrap());
    assert_eq!(names(&d), [IDENTITY_FILE]);
    store.remove().await.unwrap();
    assert!(!store.keychain_items_left().unwrap());
    assert!(names(&d).is_empty());
}

/// Removing deletes an item named for the identity even where the file holds the secrets and
/// nothing listed the item.
#[tokio::test]
async fn removing_deletes_an_item_of_the_identity_wherever_the_file_says_its_secrets_are() {
    let d = dir("remove-unlisted");
    let identity = identity();
    IdentityFile::new(&d).store(&identity).await.unwrap();
    let keychain = keychain();
    let credentials = &identity.credentials;
    let name = format!(
        "{}.{}",
        credentials.library_id().to_hex(),
        credentials.device_id().to_hex()
    );
    keychain.set(&name, b"a write that landed late").unwrap();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    store.remove().await.unwrap();
    assert!(keychain.names().is_empty());
    assert!(names(&d).is_empty());
}

/// A write that stopped after the file named its item, before the list let it go, leaves the item
/// on the list: it is not told of as left, and the next write keeps it.
#[tokio::test]
async fn an_item_the_file_names_is_never_taken_for_one_left() {
    let d = dir("named-listed");
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    let mut identity = identity();
    store.store(&identity).await.unwrap();
    let item = keychain.names();
    std::fs::write(d.join(KEYCHAIN_LEFT_FILE), format!("{}\n", item[0])).unwrap();
    assert!(!store.keychain_items_left().unwrap());
    identity.registration = Registration::Member;
    store.store(&identity).await.unwrap();
    assert_eq!(keychain.names(), item);
    same(&store.load().await.unwrap().unwrap(), &identity);
    assert_eq!(names(&d), [IDENTITY_FILE]);
}

fn item_of(identity: &Identity) -> String {
    format!(
        "{}.{}",
        identity.credentials.library_id().to_hex(),
        identity.credentials.device_id().to_hex()
    )
}

type Gate = Arc<(Mutex<bool>, std::sync::Condvar)>;

/// A keychain whose every call waits while its gate is shut.
struct Gated {
    inner: Arc<MemoryKeychain>,
    gate: Gate,
}

impl Gated {
    fn wait(&self) {
        let mut open = self.gate.0.lock().unwrap();
        while !*open {
            open = self.gate.1.wait(open).unwrap();
        }
    }
}

impl Keychain for Gated {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
        self.wait();
        self.inner.get(name)
    }

    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
        self.wait();
        self.inner.set(name, secret)
    }

    fn delete(&self, name: &str) -> Result<(), KeychainError> {
        self.wait();
        self.inner.delete(name)
    }
}

/// A keychain whose next read, once armed, runs a hook after it reads and before it answers.
struct Hooked {
    inner: Arc<MemoryKeychain>,
    hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Keychain for Hooked {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
        let read = self.inner.get(name);
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        read
    }

    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
        self.inner.set(name, secret)
    }

    fn delete(&self, name: &str) -> Result<(), KeychainError> {
        self.inner.delete(name)
    }
}

/// Two stores of one directory over one keychain, as two processes have. The first's keychain
/// calls wait behind a gate, so that its caller stops waiting for them; the second's next read
/// back, once armed, opens the gate and gives the first's thread time before it answers, so that
/// what the first left waiting runs between the second's read back and its file write.
struct Two {
    d: PathBuf,
    shared: Arc<MemoryKeychain>,
    gate: Gate,
    first: IdentityFile,
    hooked: Arc<Hooked>,
    second: IdentityFile,
}

fn two(name: &str) -> Two {
    let d = dir(name);
    let shared = keychain();
    let gate: Gate = Arc::default();
    let hooked = Arc::new(Hooked {
        inner: shared.clone(),
        hook: Mutex::new(None),
    });
    Two {
        first: IdentityFile::new(&d)
            .with_keychain(Arc::new(Gated {
                inner: shared.clone(),
                gate: gate.clone(),
            }))
            .with_keychain_wait(Duration::from_millis(100)),
        second: IdentityFile::new(&d)
            .with_keychain(hooked.clone())
            .with_keychain_wait(Duration::from_secs(5)),
        d,
        shared,
        gate,
        hooked,
    }
}

impl Two {
    fn open(&self) {
        *self.gate.0.lock().unwrap() = true;
        self.gate.1.notify_all();
    }

    fn arm(&self) {
        let gate = self.gate.clone();
        *self.hooked.hook.lock().unwrap() = Some(Box::new(move || {
            *gate.0.lock().unwrap() = true;
            gate.1.notify_all();
            std::thread::sleep(Duration::from_millis(300));
        }));
    }

    async fn second_stores(&self, identity: &Identity) {
        let _lock = SyncLock::take(&self.d).unwrap();
        self.second.store(identity).await.unwrap();
    }

    /// The second store gives back `identity`, its secrets in its item and no other.
    async fn second_keeps(&self, identity: &Identity) {
        tokio::time::sleep(Duration::from_millis(300)).await;
        same(&self.second.load().await.unwrap().unwrap(), identity);
        assert!(!self.second.secrets_in_file().unwrap());
        eventually("only the identity's item is left", || {
            self.shared.names() == [item_of(identity)]
        })
        .await;
    }
}

/// A retry of the items left whose keychain answered after its caller stopped waiting deletes
/// nothing while another process stores, and so not the item of the identity it stores again.
#[tokio::test]
async fn a_late_retry_spares_an_identity_another_store_writes_again() {
    let t = two("late-retry");
    let mut identity = identity();
    t.second_stores(&identity).await;
    let orphan = item_of(&self::identity());
    t.shared.set(&orphan, b"left").unwrap();
    std::fs::write(t.d.join(KEYCHAIN_LEFT_FILE), format!("{orphan}\n")).unwrap();
    assert!(matches!(
        kind(&t.first.load().await.unwrap_err()),
        IdentityError::KeychainUnavailable
    ));
    assert!(!t.first.remove_keychain_items_left().await.unwrap());
    t.arm();
    identity.registration = Registration::Member;
    t.second_stores(&identity).await;
    t.second_keeps(&identity).await;
}

/// What another store does while a leave's keychain call waits.
#[derive(Clone, Copy, Debug)]
enum Meanwhile {
    /// Stores another identity under the lock.
    Joins,
    /// Stores another identity without the lock, as a store the library does not call would.
    JoinsUnlocked,
    /// Stores the identity left again, and names its item.
    StoresAgain,
    /// Writes a file naming the item of the identity left, as a write that stopped before its
    /// list let the item go leaves it.
    StopsAfterItsFile,
    /// As `StopsAfterItsFile`, once the leave's keychain thread read the file it decides by and
    /// waits on the keychain.
    StopsAfterItsFileOnceAsked,
}

/// A leave whose keychain answers after it stopped waiting deletes nothing of an identity another
/// process stores meanwhile: not while that one holds the sync lock, never an item listed after
/// the leave asked, even of a store that holds no lock, and not an item a file names by then.
#[tokio::test]
async fn a_late_leave_spares_an_identity_another_store_writes() {
    for meanwhile in [
        Meanwhile::Joins,
        Meanwhile::JoinsUnlocked,
        Meanwhile::StoresAgain,
        Meanwhile::StopsAfterItsFile,
        Meanwhile::StopsAfterItsFileOnceAsked,
    ] {
        let t = two("late-leave");
        let left = identity();
        t.second_stores(&left).await;
        let written = file(&t.d);
        if !matches!(meanwhile, Meanwhile::StopsAfterItsFileOnceAsked) {
            assert!(t.first.load().await.is_err());
        }
        {
            let _lock = SyncLock::take(&t.d).unwrap();
            t.first.remove().await.unwrap();
        }
        let kept = match meanwhile {
            Meanwhile::Joins => {
                let joined = identity();
                t.arm();
                t.second_stores(&joined).await;
                joined
            }
            Meanwhile::JoinsUnlocked => {
                let joined = identity();
                t.arm();
                t.second.store(&joined).await.unwrap();
                joined
            }
            Meanwhile::StoresAgain => {
                t.second_stores(&left).await;
                t.open();
                left
            }
            Meanwhile::StopsAfterItsFile | Meanwhile::StopsAfterItsFileOnceAsked => {
                std::fs::write(t.d.join(IDENTITY_FILE), &written).unwrap();
                t.open();
                left
            }
        };
        t.second_keeps(&kept).await;
    }
}

/// A removal of an identity whose secrets were in the file, whose keychain answers late, spares
/// the item of the same identity another process stores into the keychain, whether its deletion
/// lands while that store holds the lock or after it named the item.
#[tokio::test]
async fn a_late_removal_spares_the_item_another_store_writes_of_the_same_identity() {
    for between in [true, false] {
        let t = two("late-removal");
        t.second_stores(&identity()).await;
        assert!(t.first.load().await.is_err());
        let identity = identity();
        IdentityFile::new(&t.d).store(&identity).await.unwrap();
        {
            let _lock = SyncLock::take(&t.d).unwrap();
            t.first.remove().await.unwrap();
        }
        if between {
            t.arm();
            t.second_stores(&identity).await;
        } else {
            t.second_stores(&identity).await;
            t.open();
        }
        t.second_keeps(&identity).await;
    }
}

/// A move to the keychain whose keychain answers after it stopped waiting spares an identity
/// another process stores meanwhile.
#[tokio::test]
async fn a_late_move_to_the_keychain_spares_an_identity_another_store_writes() {
    let t = two("late-move");
    IdentityFile::new(&t.d).store(&identity()).await.unwrap();
    assert!(!t.first.move_to_keychain().await.unwrap());
    let stored = identity();
    t.arm();
    t.second_stores(&stored).await;
    t.second_keeps(&stored).await;
}

/// While the file cannot be read, as one a newer build wrote, nothing is deleted, not even an
/// item still listed by a write that stopped before the list let it go, which the file may name.
#[tokio::test]
async fn nothing_is_deleted_while_the_file_cannot_be_read() {
    for (at, value) in [(4, 2), (5, 9), (8, 2)] {
        let d = dir("unreadable-listed");
        let keychain = keychain();
        let store = IdentityFile::new(&d).with_keychain(keychain.clone());
        let identity = identity();
        store.store(&identity).await.unwrap();
        std::fs::write(
            d.join(KEYCHAIN_LEFT_FILE),
            format!("{}\n", item_of(&identity)),
        )
        .unwrap();
        let mut bytes = file(&d);
        let was = bytes[at];
        bytes[at] = value;
        std::fs::write(d.join(IDENTITY_FILE), &bytes).unwrap();
        assert!(store.keychain_items_left().is_err());
        assert!(store.move_to_keychain().await.is_err());
        assert!(store.remove_keychain_items_left().await.is_err());
        assert_eq!(keychain.names(), [item_of(&identity)]);
        bytes[at] = was;
        std::fs::write(d.join(IDENTITY_FILE), &bytes).unwrap();
        same(&store.load().await.unwrap().unwrap(), &identity);
    }
}

/// A keychain whose deletions wait while its gate is shut; reads and writes answer at once.
struct SlowDelete {
    inner: Arc<MemoryKeychain>,
    gate: Gate,
}

impl Keychain for SlowDelete {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
        self.inner.get(name)
    }

    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
        self.inner.set(name, secret)
    }

    fn delete(&self, name: &str) -> Result<(), KeychainError> {
        let mut open = self.gate.0.lock().unwrap();
        while !*open {
            open = self.gate.1.wait(open).unwrap();
        }
        drop(open);
        self.inner.delete(name)
    }
}

fn open_gate(gate: &Gate) {
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
}

/// What another store does with the identity whose item a slow deletion deletes.
#[derive(Clone, Copy, Debug)]
enum Again {
    /// Moves its secrets from the file into the keychain, after a retry of the items left, which
    /// deletes none its file names.
    MovesToTheKeychain,
    /// Stores it again, after a removal.
    StoresAgain,
}

/// A deletion the keychain makes only after its store stopped waiting never lands between another
/// process's writing of an item of the same name and of the file that names it: that one waits it
/// out, or keeps the secrets in its file. The item of an identity whose secrets are in its file is
/// not deleted at all, so a move of them into the keychain has nothing to wait out.
#[tokio::test]
async fn a_deletion_slower_than_the_wait_spares_an_item_another_store_writes() {
    for again in [Again::MovesToTheKeychain, Again::StoresAgain] {
        for waits_it_out in [true, false] {
            let d = dir("slow-delete");
            let shared = keychain();
            let gate = Gate::default();
            let slow = SlowDelete {
                inner: shared.clone(),
                gate: gate.clone(),
            };
            let first = IdentityFile::new(&d)
                .with_keychain(Arc::new(slow))
                .with_keychain_wait(Duration::from_millis(100));
            let wait = if waits_it_out { 5000 } else { 300 };
            let second = IdentityFile::new(&d)
                .with_keychain(shared.clone())
                .with_keychain_wait(Duration::from_millis(wait));
            let x = identity();
            IdentityFile::new(&d).store(&x).await.unwrap();
            // The item a store that stopped waiting for the keychain left, and its listing.
            shared.set(&item_of(&x), b"late").unwrap();
            std::fs::write(d.join(KEYCHAIN_LEFT_FILE), format!("{}\n", item_of(&x))).unwrap();
            match again {
                Again::MovesToTheKeychain => {
                    assert!(first.remove_keychain_items_left().await.unwrap());
                }
                Again::StoresAgain => {
                    let _lock = SyncLock::take(&d).unwrap();
                    first.remove().await.unwrap();
                }
            }
            if waits_it_out {
                let gate = gate.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    open_gate(&gate);
                });
            }
            let in_keychain = match again {
                Again::MovesToTheKeychain => second.move_to_keychain().await.unwrap(),
                Again::StoresAgain => {
                    let _lock = SyncLock::take(&d).unwrap();
                    second.store(&x).await.unwrap();
                    !second.secrets_in_file().unwrap()
                }
            };
            let moved = waits_it_out || matches!(again, Again::MovesToTheKeychain);
            assert_eq!(in_keychain, moved, "{again:?}");
            open_gate(&gate);
            let kept = if moved { vec![item_of(&x)] } else { Vec::new() };
            eventually("the slow deletion lands", || shared.names() == kept).await;
            same(&second.load().await.unwrap().unwrap(), &x);
        }
    }
}

/// The identity a move goes to is kept beside the device's own, each with its own item, and
/// neither write nor removal of one deletes the other's item; the switch renames it over the
/// device's own and deletes the item that one named.
#[tokio::test]
async fn an_identity_for_a_move_is_kept_beside_the_devices_own_until_the_switch() {
    let d = dir("next");
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    let (own, next) = (identity(), identity());
    assert!(store.load_next().await.unwrap().is_none());
    store.store(&own).await.unwrap();
    store.store_next(&next).await.unwrap();
    same(&store.load().await.unwrap().unwrap(), &own);
    same(&store.load_next().await.unwrap().unwrap(), &next);
    let mut both = vec![item_of(&own), item_of(&next)];
    both.sort();
    assert_eq!(keychain.names(), both);
    assert!(!store.keychain_items_left().unwrap());
    assert!(!holds_secret(
        &std::fs::read(d.join(NEXT_IDENTITY_FILE)).unwrap(),
        &next
    ));

    let mut registered = own.clone();
    registered.registration = Registration::Member;
    store.store(&registered).await.unwrap();
    store.remove_next().await.unwrap();
    assert!(store.load_next().await.unwrap().is_none());
    assert_eq!(keychain.names(), [item_of(&own)]);
    store.store_next(&next).await.unwrap();
    store.remove().await.unwrap();
    same(&store.load_next().await.unwrap().unwrap(), &next);
    assert_eq!(keychain.names(), [item_of(&next)]);

    store.store(&own).await.unwrap();
    store.switch_to_next().await.unwrap();
    same(&store.load().await.unwrap().unwrap(), &next);
    assert!(store.load_next().await.unwrap().is_none());
    assert_eq!(keychain.names(), [item_of(&next)]);
    assert!(!store.keychain_items_left().unwrap());
    assert_eq!(names(&d), [IDENTITY_FILE]);
}

/// A file for a move that this build cannot read is none to load, and while it is there nothing
/// is deleted, since the item it names cannot be told from those left; once it goes, the item
/// left is deleted. One that names an item that is gone is none as well.
#[tokio::test]
async fn nothing_is_deleted_while_the_file_for_a_move_cannot_be_read() {
    for (at, value) in [(4, 2), (5, 9)] {
        let d = dir("next-unreadable");
        let keychain = keychain();
        let store = IdentityFile::new(&d).with_keychain(keychain.clone());
        let (first, next) = (identity(), identity());
        store.store_next(&next).await.unwrap();
        let mut bytes = std::fs::read(d.join(NEXT_IDENTITY_FILE)).unwrap();
        bytes[at] = value;
        std::fs::write(d.join(NEXT_IDENTITY_FILE), &bytes).unwrap();
        if value == 2 {
            assert!(
                store.load_next().await.is_err(),
                "a later format is an error"
            );
        } else {
            assert!(store.load_next().await.unwrap().is_none());
        }
        store.store(&first).await.unwrap();
        store.store(&identity()).await.unwrap();
        assert!(keychain.names().contains(&item_of(&first)));
        assert!(keychain.names().contains(&item_of(&next)));
        assert!(store.keychain_items_left().is_err());
        assert!(store.remove_keychain_items_left().await.is_err());

        store.remove_next().await.unwrap();
        assert!(store.remove_keychain_items_left().await.unwrap());
        assert!(!keychain.names().contains(&item_of(&first)));
    }

    let d = dir("next-item-gone");
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    let next = identity();
    store.store_next(&next).await.unwrap();
    keychain.delete(&item_of(&next)).unwrap();
    assert!(store.load_next().await.unwrap().is_none());
}

/// An earlier store's list of keychain items to delete is taken over once: its names go on this
/// store's list and it is removed; the item a file names stays, and a line that names no item is
/// passed over. Nothing is taken while another holds the sync lock.
#[tokio::test]
async fn an_earlier_stores_list_of_items_to_delete_is_taken_over() {
    let d = dir("older-list");
    let older = d.join("older-list-of-items");
    let keychain = keychain();
    let store = IdentityFile::new(&d).with_keychain(keychain.clone());
    assert!(store.take_keychain_left(&older, &[]).unwrap());
    let (own, left) = (identity(), identity());
    store.store(&own).await.unwrap();
    keychain.set(&item_of(&left), b"secrets").unwrap();
    std::fs::write(
        &older,
        format!("{}\nnot an item\n{}\n", item_of(&left), item_of(&own)),
    )
    .unwrap();

    {
        let _lock = SyncLock::take(&d).unwrap();
        assert!(!store.take_keychain_left(&older, &[]).unwrap());
        assert!(older.exists());
        assert!(!store.keychain_items_left().unwrap());
    }
    assert!(store.take_keychain_left(&older, &[]).unwrap());
    assert!(!older.exists());
    let listed = std::fs::read_to_string(d.join(KEYCHAIN_LEFT_FILE)).unwrap();
    assert!(!listed.contains("not an item"), "{listed}");
    assert!(store.keychain_items_left().unwrap());
    assert!(store.remove_keychain_items_left().await.unwrap());
    assert_eq!(keychain.names(), [item_of(&own)]);
    same(&store.load().await.unwrap().unwrap(), &own);
    assert!(store.take_keychain_left(&older, &[]).unwrap());
}

/// Nothing of an earlier store's list is taken while a file in which it kept an identity is
/// there, since an item listed may be that identity's: once the file goes, it is.
#[tokio::test]
async fn an_earlier_stores_list_is_not_taken_while_its_identities_are_there() {
    for kept in ["older-identity", "older-identity-next"] {
        let d = dir("older-identities");
        let older = d.join("older-list-of-items");
        let identities = [d.join("older-identity"), d.join("older-identity-next")];
        let identities = [identities[0].as_path(), identities[1].as_path()];
        let keychain = keychain();
        let store = IdentityFile::new(&d).with_keychain(keychain.clone());
        let (own, theirs) = (identity(), identity());
        store.store(&own).await.unwrap();
        keychain.set(&item_of(&theirs), b"secrets").unwrap();
        std::fs::write(&older, format!("{}\n", item_of(&theirs))).unwrap();
        std::fs::write(d.join(kept), b"an identity this store cannot read").unwrap();

        assert!(
            !store.take_keychain_left(&older, &identities).unwrap(),
            "{kept}"
        );
        assert!(older.exists(), "{kept}");
        assert!(!store.keychain_items_left().unwrap(), "{kept}");
        assert!(store.remove_keychain_items_left().await.unwrap(), "{kept}");
        store.store(&identity()).await.unwrap();
        assert!(keychain.names().contains(&item_of(&theirs)), "{kept}");

        std::fs::remove_file(d.join(kept)).unwrap();
        assert!(
            store.take_keychain_left(&older, &identities).unwrap(),
            "{kept}"
        );
        assert!(!older.exists(), "{kept}");
        assert!(store.remove_keychain_items_left().await.unwrap(), "{kept}");
        assert!(!keychain.names().contains(&item_of(&theirs)), "{kept}");
    }
}

#[tokio::test]
async fn identity_cleanup_preserves_files_with_similar_names() {
    let d = dir("keep-similar");
    let store = IdentityFile::new(&d);
    let backups = [".identity.notes", ".identity.1.2.old", ".identity.01.2"];
    for name in backups {
        std::fs::write(d.join(name), b"keep").unwrap();
    }
    store.store(&identity()).await.unwrap();
    store.remove().await.unwrap();
    for name in backups {
        assert_eq!(std::fs::read(d.join(name)).unwrap(), b"keep");
    }
}

/// Keep the identity and its keychain item together if we cannot even
/// open the directory for the sync that must precede keychain cleanup.
#[cfg(unix)]
#[tokio::test]
async fn identity_removal_requires_a_directory_handle_before_unlinking() {
    use std::os::unix::fs::PermissionsExt;

    for next in [false, true] {
        let d = dir("remove-directory-sync").join("state");
        let keychain = keychain();
        let store = IdentityFile::new(&d).with_keychain(keychain.clone());
        store.remove().await.unwrap();
        store.remove_next().await.unwrap();
        assert!(!d.exists());
        let saved = identity();
        if next {
            store.store_next(&saved).await.unwrap();
        } else {
            store.store(&saved).await.unwrap();
        }
        let original = std::fs::metadata(&d).unwrap().permissions();
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o300)).unwrap();
        let result = if next {
            store.remove_next().await
        } else {
            store.remove().await
        };
        std::fs::set_permissions(&d, original).unwrap();
        assert!(
            matches!(result.unwrap_err().downcast_ref::<IdentityError>(),
            Some(IdentityError::Io(e)) if e.kind() == std::io::ErrorKind::PermissionDenied)
        );
        assert_eq!(keychain.names(), [item_of(&saved)]);
        if next {
            same(&store.load_next().await.unwrap().unwrap(), &saved);
            store.remove_next().await.unwrap();
            assert!(store.load_next().await.unwrap().is_none());
        } else {
            same(&store.load().await.unwrap().unwrap(), &saved);
            store.remove().await.unwrap();
            assert!(store.load().await.unwrap().is_none());
        }
        assert!(keychain.names().is_empty());
    }
}

/// An app build without a keychain can save an identity previously stored
/// by a build with one. The old item must stay tracked across that change.
#[tokio::test]
async fn file_only_rewrites_keep_the_previous_keychain_item_tracked() {
    for next in [false, true] {
        for replace in [false, true] {
            let d = dir("file-only-rewrite");
            let keychain = keychain();
            let store = IdentityFile::new(&d).with_keychain(keychain.clone());
            let mut saved = identity();
            if next {
                store.store_next(&saved).await.unwrap();
            } else {
                store.store(&saved).await.unwrap();
            }
            let old = item_of(&saved);
            let plain = IdentityFile::new(&d);
            saved.registration = Registration::Member;
            if next {
                plain.store_next(&saved).await.unwrap();
                same(&plain.load_next().await.unwrap().unwrap(), &saved);
            } else {
                plain.store(&saved).await.unwrap();
                same(&plain.load().await.unwrap().unwrap(), &saved);
            }
            assert!(!store.keychain_items_left().unwrap());
            assert!(store.remove_keychain_items_left().await.unwrap());
            assert_eq!(keychain.names(), std::slice::from_ref(&old));
            match (next, replace) {
                (true, true) => plain.store_next(&identity()).await.unwrap(),
                (true, false) => plain.remove_next().await.unwrap(),
                (false, true) => plain.store(&identity()).await.unwrap(),
                (false, false) => plain.remove().await.unwrap(),
            }
            let reopened = IdentityFile::new(&d).with_keychain(keychain.clone());
            assert_eq!(keychain.names(), [old]);
            assert!(
                reopened.keychain_items_left().unwrap(),
                "next={next} replace={replace}"
            );
            assert!(reopened.remove_keychain_items_left().await.unwrap());
            assert!(keychain.names().is_empty());
            assert!(!reopened.keychain_items_left().unwrap());
        }
    }
}

/// Losing the last file naming an item without recording it would make
/// retrying cleanup impossible. A failed save must leave the file usable.
#[tokio::test]
async fn an_unwritable_cleanup_list_preserves_the_last_reference_to_an_item() {
    for operation in ["remove", "replace", "rewrite", "switch"] {
        let d = dir("list-failure");
        let keychain = keychain();
        let store = IdentityFile::new(&d).with_keychain(keychain.clone());
        let saved = identity();
        store.store(&saved).await.unwrap();
        let plain = IdentityFile::new(&d);
        let other = identity();
        if operation == "switch" {
            plain.store_next(&other).await.unwrap();
        }
        let list = d.join(KEYCHAIN_LEFT_FILE);
        std::fs::create_dir(&list).unwrap();
        let result = match operation {
            "remove" => plain.remove().await,
            "replace" => plain.store(&other).await,
            "rewrite" => plain.store(&saved).await,
            _ => plain.switch_to_next().await,
        };
        std::fs::rename(&list, d.join("aside")).unwrap();
        assert!(result.is_err(), "{operation}");
        same(&store.load().await.unwrap().unwrap(), &saved);
        assert!(!store.secrets_in_file().unwrap());
        assert_eq!(keychain.names(), [item_of(&saved)]);
        if operation == "switch" {
            same(&plain.load_next().await.unwrap().unwrap(), &other);
            plain.switch_to_next().await.unwrap();
        } else {
            plain.remove().await.unwrap();
        }
        assert!(store.keychain_items_left().unwrap());
        assert!(store.remove_keychain_items_left().await.unwrap());
        assert!(keychain.names().is_empty());
    }
}

/// The directory permits unlink and rename even though the identity cannot
/// currently be read. Keep its only reference to the keychain until retry.
#[cfg(unix)]
#[tokio::test]
async fn an_identity_read_error_preserves_both_files_for_retry() {
    use std::os::unix::fs::PermissionsExt;

    for operation in ["replace", "replace-next", "remove", "remove-next", "switch"] {
        let d = dir("read-before-change");
        let keychain = keychain();
        let store = IdentityFile::new(&d).with_keychain(keychain.clone());
        let (own, next, fresh) = (identity(), identity(), identity());
        store.store(&own).await.unwrap();
        store.store_next(&next).await.unwrap();
        let items = keychain.names();
        let path = d.join(if operation.ends_with("-next") {
            NEXT_IDENTITY_FILE
        } else {
            IDENTITY_FILE
        });
        let change = async || match operation {
            "replace" => store.store(&fresh).await,
            "replace-next" => store.store_next(&fresh).await,
            "remove" => store.remove().await,
            "remove-next" => store.remove_next().await,
            _ => store.switch_to_next().await,
        };
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o200)).unwrap();
        let result = change().await;
        if path.exists() {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert!(
            matches!(result.as_ref().err().map(kind),
            Some(IdentityError::Io(e)) if e.kind() == std::io::ErrorKind::PermissionDenied),
            "{operation}"
        );
        same(&store.load().await.unwrap().unwrap(), &own);
        same(&store.load_next().await.unwrap().unwrap(), &next);
        assert_eq!(keychain.names(), items);
        assert!(!store.keychain_items_left().unwrap());
        change().await.unwrap();
        let removed = if operation.ends_with("-next") {
            &next
        } else {
            &own
        };
        assert!(!keychain.names().contains(&item_of(removed)));
        assert!(!store.keychain_items_left().unwrap());
    }
}
