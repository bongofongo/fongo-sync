//! [`IdentityFile`], a [`CredentialStore`] that keeps the device's [`Identity`] in one file of
//! the library's state directory, and its secrets in a [`Keychain`] where one takes them, so that
//! a copy of the directory need carry no secret.
//!
//! The file, [`IDENTITY_FILE`], is binary: four magic bytes ([`IdentityFile::with_magic`]) and a
//! format byte, 1. Then a byte for the purpose (1 create, 2 join), one for the registration (0
//! pending, 1 member, 2 otherwise), one for where the secrets are (0 in this file, 1 in the
//! keychain) and one for whether a create went out with them ([`Identity::create_sent`]: 0 no,
//! 1 it may have); the server's name, as a big-endian `u16` length and its UTF-8 bytes; the
//! library's id and the device's id, 16 bytes each; a byte for the link to a hosted site
//! ([`Link`]: 0 none, 1 a link without a grant, 2 with a grant, 3 revoked), and for a link the
//! site's origin, as the server's name is; and, for secrets in the file, the secrets. Those are a
//! byte saying whether a grant follows (0 or 1), the grant, as the server's name is, and the
//! credentials ([`Credentials::to_bytes`]) to the end. A keychain item is named by the two ids in
//! hex, joined by a dot, and holds four magic bytes of its own, a format byte 1 and the secrets.
//! A file of a later format reads as [`IdentityError::Newer`].
//!
//! The file is written to a temporary file beside it, synced, and renamed over it; on Unix only
//! its owner can read it (0600), elsewhere it takes the directory's permissions. A keychain item
//! is written, and read back, before the file that names it, so a stop between the two leaves
//! the file as it was, which still reads. Where the keychain refuses the secrets, is not there or
//! does not answer in time, they are kept in the file, behind those permissions alone, and
//! [`IdentityFile::secrets_in_file`] says so. An item written before keeps what it held, such as
//! a grant since replaced in the file, until the secrets go back into the keychain
//! ([`IdentityFile::move_to_keychain`], or a later store the keychain takes); it is not read
//! while the file holds them.
//!
//! The identity of a library a move goes to ([`CredentialStore::store_next`]) is kept in a file of
//! the same format beside it, [`NEXT_IDENTITY_FILE`], until the move switches to it, which renames
//! it over [`IDENTITY_FILE`].
//!
//! A keychain item holds the device's live secrets, so none is to outlive a file's naming it. A
//! file names the item of its identity, whether the secrets are in the item or in the file.
//! Before an item is written its name goes on a list beside the files, [`KEYCHAIN_LEFT_FILE`],
//! one name a line, and every write and removal deletes the items on the list that no file names:
//! one no file names any longer, or one a locked keychain kept at a removal, once the keychain
//! answers. A name comes off the list once a file names its item as holding the secrets. It stays
//! on the list while the file holds the secrets itself, since the keychain may have taken them
//! after the store stopped waiting for it, and such an item goes once its identity is removed or
//! replaced, never while another process may be moving those secrets into the keychain.
//! This includes a rewrite by a store without a keychain. If the cleanup list cannot
//! record a known item, the operation fails before removing its file reference.
//! [`IdentityFile::keychain_items_left`] says whether any is left. While a file is there that
//! cannot be read, nothing is deleted, since the item it names cannot be told from those left.
//! The keychain calls of one store run one at a time on a thread of their own, in the order they
//! were made, so that a deletion lands after a write the keychain answered late. A deletion the
//! caller stopped waiting for is made only under the library's [`SyncLock`], and only of a name
//! that was on the list when the caller asked for it.
//!
//! Another process may write an item of the same name as one being deleted, as when it stores
//! again the identity just removed, and a deletion the keychain is slow to make could land after
//! that write. So each deletion, with the read of the file it is decided by, is made under an OS
//! lock on [`KEYCHAIN_LOCK_FILE`] beside the file, and a write holds it from the item's writing
//! to the file's: a write that cannot have it within [`IdentityFile::with_keychain_wait`] keeps
//! the secrets in the file, and a deletion that cannot have it at once leaves its name on the
//! list.
//!
//! No two processes may write one directory's identity at once: the later would replace the
//! other's, and delete the keychain item its secrets are in. The library's create, join, leave and
//! moves store and remove it under the library's [`SyncLock`]; [`IdentityFile::move_to_keychain`]
//! and [`IdentityFile::remove_keychain_items_left`] take the lock themselves.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use fongo_sync_client::Credentials;
use fongo_sync_client::protocol::{DeviceId, LibraryId};
use zeroize::Zeroizing;

use crate::hosted::{Grant, Link, LinkSeen};
use crate::keychain::{Keychain, KeychainError};
use crate::library::BoxError;
use crate::membership::{CredentialStore, Identity, Peeked, Purpose, Registration};
use crate::round::{SyncError, SyncLock};

/// The name of [`IdentityFile`]'s file in the state directory.
pub const IDENTITY_FILE: &str = "identity";

/// The name of [`IdentityFile`]'s file of the identity a move goes to, beside [`IDENTITY_FILE`].
pub const NEXT_IDENTITY_FILE: &str = "identity-next";

/// The name of the list beside [`IDENTITY_FILE`] of the keychain items [`IdentityFile`] is to
/// delete. It names nothing secret, and is there only while it names one.
pub const KEYCHAIN_LEFT_FILE: &str = "identity-keychain-left";

/// The name of the file beside [`IDENTITY_FILE`] whose OS lock [`IdentityFile`] holds while it
/// writes a keychain item and the file that names it, and while it deletes items. It holds
/// nothing.
pub const KEYCHAIN_LOCK_FILE: &str = "identity-keychain.lock";

const FORMAT: u8 = 1;
const ITEM_FORMAT: u8 = 1;
const TEMPORARY: &str = ".identity.";

/// A temporary file older than this was left by a write that stopped part-way, as in a crash.
const LEFT_TEMPORARY: Duration = Duration::from_secs(60);

/// Why an [`IdentityFile`] could not be read or written. [`CredentialStore`]'s calls box it:
/// downcast the error to tell one from another.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum IdentityError {
    /// The file is not one this build wrote. What it holds is never shown.
    #[error("the device's identity file is not one this version reads")]
    Unreadable,
    /// The file names a keychain item that is gone, or holds something else than this device's
    /// secrets, as another device's. What it holds is never shown.
    #[error("the keychain item that holds the device's secrets is gone or holds something else")]
    UnreadableItem,
    /// The file is of a later format, written by a newer version of the application.
    #[error("the device's identity was stored by a newer version of the application")]
    Newer,
    /// The file names a keychain item, and the keychain cannot be read now: none, locked, or not
    /// answering in time ([`IdentityFile::with_keychain_wait`]).
    #[error("the device's secrets are in a keychain that cannot be read now")]
    KeychainUnavailable,
    /// The server's name is longer than the file holds (65,535 bytes).
    #[error("the server's name is too long to store")]
    ServerTooLong,
    /// The hosted site's origin, or its grant, is longer than the file holds (65,535 bytes).
    #[error("the hosted site's origin or grant is too long to store")]
    SiteTooLong,
    #[error("the device's identity file could not be read or written")]
    Io(#[source] std::io::Error),
}

/// The device's [`Identity`] in [`IDENTITY_FILE`] of a library's state directory, with its
/// secrets in a [`Keychain`] where one is given and takes them, and in the file otherwise.
pub struct IdentityFile {
    dir: PathBuf,
    keychain: Option<Arc<dyn Keychain>>,
    magic: [u8; 4],
    item_magic: [u8; 4],
    wait: Duration,
    /// The thread that makes the keychain calls, one at a time in the order they were sent,
    /// started at the first.
    calls: OnceLock<Option<Sender<Call>>>,
    left: Left,
}

type Call = Box<dyn FnOnce(&dyn Keychain) + Send>;

/// What the file holds.
struct Decoded {
    purpose: Purpose,
    registration: Registration,
    create_sent: bool,
    server: String,
    library: LibraryId,
    device: DeviceId,
    link: Option<(String, Linked)>,
    secrets: Secrets,
}

/// What the file says of its link.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Linked {
    Open,
    Granted,
    Revoked,
}

enum Secrets {
    Here(Box<Held>),
    InKeychain,
}

/// The secrets, in the file or in a keychain item.
struct Held {
    credentials: Credentials,
    grant: Option<Grant>,
}

impl Decoded {
    /// The identity the file holds, with `held` its secrets.
    fn identity(self, held: Held) -> Identity {
        let mut identity = Identity::new(held.credentials, self.server, self.purpose);
        identity.registration = self.registration;
        identity.create_sent = self.create_sent;
        identity.link = self.link.map(|(site, linked)| Link {
            site,
            revoked: linked == Linked::Revoked && held.grant.is_none(),
            grant: held.grant,
        });
        identity
    }

    fn peeked(&self) -> Peeked {
        Peeked::new(
            self.library,
            self.server.clone(),
            self.purpose,
            self.registration,
            self.link.as_ref().map(|(site, linked)| LinkSeen {
                site: site.clone(),
                granted: *linked == Linked::Granted,
                revoked: *linked == Linked::Revoked,
            }),
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    File,
    Keychain,
}

/// How a write of the secrets to the keychain went.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stored {
    /// Taken, and given back as written.
    Yes,
    /// Refused: nothing was written.
    Refused,
    /// No answer in time, or not given back as written: an item may be there.
    Unsure,
}

impl IdentityFile {
    /// The identity file of the state directory `dir`, with no keychain: the secrets stay in the
    /// file. The magic bytes are `FSID` for the file and `FSIK` for a keychain item.
    pub fn new(dir: impl Into<PathBuf>) -> IdentityFile {
        let dir = dir.into();
        IdentityFile {
            left: Left {
                dir: dir.clone(),
                turn: Arc::default(),
            },
            dir,
            keychain: None,
            magic: *b"FSID",
            item_magic: *b"FSIK",
            wait: Duration::from_secs(60),
            calls: OnceLock::new(),
        }
    }

    /// Keeps the secrets in `keychain` where it takes them.
    pub fn with_keychain(mut self, keychain: Arc<dyn Keychain>) -> IdentityFile {
        self.keychain = Some(keychain);
        self
    }

    /// The application's own magic bytes, for the file and for a keychain item, so that neither
    /// reads as another application's.
    pub fn with_magic(mut self, file: [u8; 4], item: [u8; 4]) -> IdentityFile {
        self.magic = file;
        self.item_magic = item;
        self
    }

    /// How long a keychain call may take, an unlock prompt answered included, before the
    /// keychain counts as not there. Default 60 s. A call waits for the calls made before it, so
    /// a write that puts the secrets in the file after one the keychain did not answer may wait
    /// twice as long.
    pub fn with_keychain_wait(mut self, wait: Duration) -> IdentityFile {
        self.wait = wait;
        self
    }

    /// The file's path.
    pub fn path(&self) -> PathBuf {
        self.dir.join(IDENTITY_FILE)
    }

    /// Whether the stored identity's secrets are in the file: `false` where none is stored or they
    /// are in the keychain. With a keychain given, `true` means it refused them, was not there or
    /// did not answer in time when the identity was stored, so that the secrets are protected by
    /// the file's permissions alone (0600 on Unix): tell the user, and offer to try again with
    /// [`IdentityFile::move_to_keychain`].
    pub fn secrets_in_file(&self) -> Result<bool, IdentityError> {
        Ok(self
            .read_file()?
            .is_some_and(|decoded| matches!(decoded.secrets, Secrets::Here(_))))
    }

    /// Whether keychain items are left that no file names any longer: an item the keychain took
    /// after the store stopped waiting for it, once its identity is removed or replaced, or one it
    /// kept when it could not be asked to delete it, as when it was locked as the identity was
    /// removed, or as a move switched from it. Each holds a device's live secrets: tell the user, and offer to try again
    /// with [`IdentityFile::remove_keychain_items_left`]. The next write deletes them too. Fails
    /// as a read of either file fails, since an item the file that cannot be read names cannot
    /// then be told from those left.
    pub fn keychain_items_left(&self) -> Result<bool, IdentityError> {
        let named = named_items(&self.dir, &self.magic)?;
        Ok(self
            .left
            .read()
            .map_err(IdentityError::Io)?
            .iter()
            .any(|name| !named.contains(name)))
    }

    /// Deletes the items [`IdentityFile::keychain_items_left`] tells of, under the library's
    /// [`SyncLock`]; whether none is left. `false` at once where another process holds the lock.
    pub async fn remove_keychain_items_left(&self) -> Result<bool, IdentityError> {
        if !self.keychain_items_left()? {
            return Ok(true);
        }
        let Some(_lock) = self.sync_lock()? else {
            return Ok(false);
        };
        Ok(self.tidy(None).await)
    }

    /// Takes over `older`, a list of keychain items to delete that an earlier store of this
    /// library's identity kept over the same keychain, of the same form as [`KEYCHAIN_LEFT_FILE`]:
    /// its names go on this store's list, and it is removed, so that one list alone deletes items
    /// of that keychain. A line that names no item is passed over. Call it as the application
    /// starts, before any other call, where an earlier build kept such a list; with none there it
    /// does nothing. Whether none is left: `false` at once where another process holds the
    /// library's [`SyncLock`], under which it runs.
    ///
    /// `older_identities` are the files in which the earlier store kept identities. An item they
    /// name is live, and this store cannot read them to tell, so while any of them is there
    /// nothing is taken, and the answer is `false`: store the identities they hold here, and
    /// remove them, first.
    pub fn take_keychain_left(
        &self,
        older: &Path,
        older_identities: &[&Path],
    ) -> Result<bool, IdentityError> {
        if older == self.dir.join(KEYCHAIN_LEFT_FILE) {
            return Ok(true);
        }
        let read = || match std::fs::read_to_string(older) {
            Ok(text) => Ok(Some(text)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(IdentityError::Io(e)),
        };
        if read()?.is_none() {
            return Ok(true);
        }
        let Some(_lock) = self.sync_lock()? else {
            return Ok(false);
        };
        let Some(text) = read()? else {
            return Ok(true);
        };
        for identity in older_identities {
            if std::fs::symlink_metadata(identity).is_ok() {
                return Ok(false);
            }
        }
        let names = text
            .lines()
            .filter(|line| is_item_name(line))
            .map(str::to_owned);
        self.left
            .change(|listed| listed.extend(names))
            .map_err(IdentityError::Io)?;
        std::fs::remove_file(older).map_err(IdentityError::Io)?;
        #[cfg(unix)]
        if let Some(dir) = older.parent().filter(|dir| !dir.as_os_str().is_empty()) {
            std::fs::File::open(dir)
                .and_then(|dir| dir.sync_all())
                .map_err(IdentityError::Io)?;
        }
        Ok(true)
    }

    /// Moves secrets the file holds into the keychain, where one takes them now, leaving the
    /// identity as it was; whether they moved. It deletes the items
    /// [`IdentityFile::keychain_items_left`] tells of as well. Call it as the application starts,
    /// so that a device whose keychain was locked or missing when its identity was stored moves
    /// its secrets there once it answers. It runs under the library's [`SyncLock`], and moves
    /// nothing where another process holds it.
    pub async fn move_to_keychain(&self) -> Result<bool, IdentityError> {
        if self.keychain.is_none() {
            return Ok(false);
        }
        let here = matches!(
            self.read_file()?,
            Some(Decoded {
                secrets: Secrets::Here(_),
                ..
            })
        );
        if !here && !self.keychain_items_left().unwrap_or(true) {
            return Ok(false);
        }
        let Some(_lock) = self.sync_lock()? else {
            return Ok(false);
        };
        let Some(mut decoded) = self.read_file()? else {
            self.tidy(None).await;
            return Ok(false);
        };
        let Secrets::Here(held) = std::mem::replace(&mut decoded.secrets, Secrets::InKeychain)
        else {
            self.tidy(None).await;
            return Ok(false);
        };
        let identity = decoded.identity(*held);
        let (stored, writing) = self.to_keychain(&identity).await;
        let written = if stored == Stored::Yes {
            self.encode(&identity, Place::Keychain).and_then(|bytes| {
                write_file(&self.dir, IDENTITY_FILE, &bytes).map_err(IdentityError::Io)
            })
        } else {
            Ok(())
        };
        drop(writing);
        self.tidy(None).await;
        written?;
        Ok(stored == Stored::Yes)
    }

    fn sync_lock(&self) -> Result<Option<SyncLock>, IdentityError> {
        match SyncLock::take(&self.dir) {
            Ok(lock) => Ok(Some(lock)),
            Err(SyncError::Lock(e)) => Err(IdentityError::Io(e)),
            Err(_) => Ok(None),
        }
    }

    async fn read_identity(&self, file: &str) -> Result<Option<Identity>, IdentityError> {
        let Some(decoded) = read_file(&self.dir, file, &self.magic)? else {
            return Ok(None);
        };
        let mut decoded = decoded;
        let held = match std::mem::replace(&mut decoded.secrets, Secrets::InKeychain) {
            Secrets::Here(held) => *held,
            Secrets::InKeychain => {
                let name = item_name(decoded.library, decoded.device);
                let item = self
                    .call(move |keychain, _| keychain.get(&name))
                    .await
                    .and_then(Result::ok)
                    .ok_or(IdentityError::KeychainUnavailable)?;
                let held = item
                    .and_then(|item| self.decode_item(&item))
                    .ok_or(IdentityError::UnreadableItem)?;
                if held.credentials.library_id() != decoded.library
                    || held.credentials.device_id() != decoded.device
                {
                    return Err(IdentityError::UnreadableItem);
                }
                held
            }
        };
        Ok(Some(decoded.identity(held)))
    }

    /// The identity in `file` without its secrets; an error where it cannot be read.
    fn peek_file(&self, file: &str) -> Result<Option<Peeked>, IdentityError> {
        Ok(read_file(&self.dir, file, &self.magic)?.map(|decoded| decoded.peeked()))
    }

    /// Explicit replacement or removal can discard an unrecognized format.
    /// An I/O error, however, can hide a readable keychain reference until
    /// the next attempt. Preserve the file in that case.
    fn before_change(&self, file: &str) -> Result<Option<Decoded>, IdentityError> {
        match read_file(&self.dir, file, &self.magic) {
            Err(IdentityError::Unreadable | IdentityError::Newer) => Ok(None),
            result => result,
        }
    }

    async fn write_identity(&self, file: &str, identity: &Identity) -> Result<(), IdentityError> {
        u16::try_from(identity.server.len()).map_err(|_| IdentityError::ServerTooLong)?;
        // A store without a keychain can rewrite the very same identity
        // with its secrets in the file. Track the old item before losing
        // that reference, even when the two device ids are identical.
        if let Some(before) = self.before_change(file)?.and_then(named) {
            self.list(&before)?;
        }
        let (stored, writing) = self.to_keychain(identity).await;
        let place = match stored {
            Stored::Yes => Place::Keychain,
            Stored::Refused | Stored::Unsure => Place::File,
        };
        let written = self
            .encode(identity, place)
            .and_then(|bytes| write_file(&self.dir, file, &bytes).map_err(IdentityError::Io));
        drop(writing);
        self.tidy(None).await;
        written
    }

    fn unlink_identity(&self, file: &str) -> Result<Option<String>, IdentityError> {
        // Obtain the directory handle before changing either the identity or
        // the cleanup list. A missing state directory has nothing to remove.
        #[cfg(unix)]
        let directory = match File::open(self.dir.join(".")) {
            Ok(dir) => dir,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(IdentityError::Io(e)),
        };
        let decoded = self.before_change(file)?;
        let mut also = None;
        if let Some(decoded) = decoded {
            let name = item_name(decoded.library, decoded.device);
            match decoded.secrets {
                Secrets::InKeychain => self.list(&name)?,
                Secrets::Here(_) => also = Some(name),
            }
        }
        match std::fs::remove_file(self.dir.join(file)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(IdentityError::Io(e));
            }
            _ => {}
        }
        remove_temporaries(&self.dir, Duration::ZERO);
        // A crash must not restore a file after its keychain item is gone.
        // Retry this step even when an earlier attempt already unlinked it.
        #[cfg(unix)]
        directory.sync_all().map_err(IdentityError::Io)?;
        Ok(also)
    }

    async fn remove_identity(&self, file: &str) -> Result<(), IdentityError> {
        let also = self.unlink_identity(file)?;
        if !self.tidy(also).await {
            tracing::warn!(
                "the keychain could not be asked to remove this device's secret; a later write removes it"
            );
        }
        Ok(())
    }

    /// Renames the file of the identity a move goes to over the device's own, after listing the
    /// keychain item the device's own names.
    async fn switch_identity(&self) -> Result<(), IdentityError> {
        let next = read_file(&self.dir, NEXT_IDENTITY_FILE, &self.magic)?.ok_or_else(|| {
            IdentityError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no identity is stored for a move",
            ))
        })?;
        let now = named(next);
        if let Some(before) = self.before_change(IDENTITY_FILE)?.and_then(named)
            && Some(&before) != now.as_ref()
        {
            self.list(&before)?;
        }
        // A deletion reads the two files one after the other, and must not see the rename
        // between its reads.
        let renaming = match self.keychain {
            Some(_) => Some(
                self.keychain_lock()
                    .await
                    .ok_or(IdentityError::KeychainUnavailable)?,
            ),
            None => None,
        };
        std::fs::rename(
            self.dir.join(NEXT_IDENTITY_FILE),
            self.dir.join(IDENTITY_FILE),
        )
        .map_err(IdentityError::Io)?;
        #[cfg(unix)]
        std::fs::File::open(&self.dir)
            .and_then(|dir| dir.sync_all())
            .map_err(IdentityError::Io)?;
        drop(renaming);
        self.tidy(None).await;
        Ok(())
    }

    fn read_file(&self) -> Result<Option<Decoded>, IdentityError> {
        read_file(&self.dir, IDENTITY_FILE, &self.magic)
    }

    fn encode(
        &self,
        identity: &Identity,
        place: Place,
    ) -> Result<Zeroizing<Vec<u8>>, IdentityError> {
        let credentials = &identity.credentials;
        let server = identity.server.as_bytes();
        let length = u16::try_from(server.len()).map_err(|_| IdentityError::ServerTooLong)?;
        let mut out = Zeroizing::new(Vec::with_capacity(256));
        out.extend_from_slice(&self.magic);
        out.push(FORMAT);
        out.push(match identity.purpose {
            Purpose::Create => 1,
            Purpose::Join => 2,
        });
        out.push(match identity.registration {
            Registration::Pending => 0,
            Registration::Member => 1,
            Registration::Otherwise => 2,
        });
        out.push(match place {
            Place::File => 0,
            Place::Keychain => 1,
        });
        out.push(u8::from(identity.create_sent));
        out.extend_from_slice(&length.to_be_bytes());
        out.extend_from_slice(server);
        out.extend_from_slice(&credentials.library_id().0);
        out.extend_from_slice(&credentials.device_id().0);
        match &identity.link {
            None => out.push(0),
            Some(link) => {
                let site = link.site.as_bytes();
                let length = u16::try_from(site.len()).map_err(|_| IdentityError::SiteTooLong)?;
                out.push(match (&link.grant, link.revoked) {
                    (Some(_), _) => 2,
                    (None, true) => 3,
                    (None, false) => 1,
                });
                out.extend_from_slice(&length.to_be_bytes());
                out.extend_from_slice(site);
            }
        }
        if place == Place::File {
            encode_secrets(&mut out, identity)?;
        }
        Ok(out)
    }

    fn encode_item(&self, identity: &Identity) -> Result<Zeroizing<Vec<u8>>, IdentityError> {
        let mut out = Zeroizing::new(Vec::with_capacity(256));
        out.extend_from_slice(&self.item_magic);
        out.push(ITEM_FORMAT);
        encode_secrets(&mut out, identity)?;
        Ok(out)
    }

    fn decode_item(&self, item: &[u8]) -> Option<Held> {
        let rest = item.strip_prefix(&self.item_magic[..])?;
        let (&ITEM_FORMAT, rest) = rest.split_first()? else {
            return None;
        };
        decode_secrets(rest)
    }

    /// Record an existing item before replacing or removing the file
    /// that names it. If this fails, leave the identity available for retry.
    fn list(&self, name: &str) -> Result<(), IdentityError> {
        self.left
            .change(|names| names.push(name.to_owned()))
            .map_err(IdentityError::Io)?;
        Ok(())
    }

    /// Writes credentials to the keychain and reads them back under the
    /// lock on [`KEYCHAIN_LOCK_FILE`], returned until the file is written.
    /// On refusal, remove only a listing added by this attempt.
    async fn to_keychain(&self, identity: &Identity) -> (Stored, Option<KeychainLock>) {
        if self.keychain.is_none() {
            return (Stored::Refused, None);
        }
        let Ok(item) = self.encode_item(identity) else {
            return (Stored::Refused, None);
        };
        let credentials = &identity.credentials;
        let name = item_name(credentials.library_id(), credentials.device_id());
        let mut listed = false;
        if let Err(error) = self.left.change(|names| {
            listed = names.contains(&name);
            names.push(name.clone());
        }) {
            tracing::warn!(%error, "the list of keychain items to delete could not be written");
            return (Stored::Refused, None);
        }
        let Some(writing) = self.keychain_lock().await else {
            tracing::warn!(
                "another process is changing the keychain; this device's secret stays in the identity file"
            );
            return (Stored::Unsure, None);
        };
        let called = name.clone();
        let stored = match self
            .call(move |keychain, _| {
                keychain.set(&called, &item)?;
                Ok::<_, KeychainError>(
                    matches!(keychain.get(&called), Ok(Some(back)) if back[..] == item[..]),
                )
            })
            .await
        {
            Some(Ok(true)) => Stored::Yes,
            Some(Err(error)) => {
                if error == KeychainError::Failed {
                    tracing::warn!(
                        "the keychain refused this device's secret; it stays in the identity file"
                    );
                }
                Stored::Refused
            }
            Some(Ok(false)) => {
                tracing::warn!(
                    "the keychain did not give back this device's secret; it stays in the identity file"
                );
                Stored::Unsure
            }
            None => Stored::Unsure,
        };
        if stored == Stored::Refused
            && !listed
            && let Err(error) = self.left.change(|names| names.retain(|n| *n != name))
        {
            tracing::warn!(%error, "the list of keychain items to delete could not be written");
        }
        (stored, Some(writing))
    }

    /// The lock on [`KEYCHAIN_LOCK_FILE`], waited for as long as a keychain call is.
    async fn keychain_lock(&self) -> Option<KeychainLock> {
        let until = Instant::now() + self.wait;
        loop {
            if let Some(lock) = KeychainLock::take(&self.dir) {
                return Some(lock);
            }
            if Instant::now() >= until {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Deletes the items on the list that the files do not name, and `also` where it is there;
    /// whether none of those is left on the list. A name a file names as holding its secrets comes
    /// off the list, and one of a file that holds its secrets itself stays on it. Each deletion is
    /// made under
    /// the lock on [`KEYCHAIN_LOCK_FILE`], and only once the caller still waits, and so holds
    /// the library's [`SyncLock`], or the lock is taken here, and the files, read again, do not
    /// name the item. Deletes nothing while a file is there that cannot be read, or while
    /// another holds either lock.
    async fn tidy(&self, also: Option<String>) -> bool {
        let Ok(named) = named_items(&self.dir, &self.magic) else {
            tracing::warn!(
                "an identity file cannot be read, so no keychain item it may name is deleted"
            );
            return false;
        };
        let names = match self
            .left
            .change(|names| names.retain(|name| !named.held.contains(name)))
        {
            Ok(names) => names,
            Err(error) => {
                tracing::warn!(%error, "the list of keychain items to delete could not be written");
                return false;
            }
        };
        let names: Vec<String> = names
            .into_iter()
            .filter(|name| !named.contains(name))
            .collect();
        if names.is_empty() && also.is_none() {
            return true;
        }
        let (left, dir, magic) = (self.left.clone(), self.dir.clone(), self.magic);
        self.call(move |keychain, waiting| {
            let mut lock = None;
            let mut settle = |name: &str| {
                // A keychain that does not answer answers the read only once it answers at all,
                // so the rest is asked after it.
                let _ = keychain.get(name);
                let Some(_deleting) = KeychainLock::take(&dir) else {
                    return Settled::Left;
                };
                if !waiting()
                    && lock
                        .get_or_insert_with(|| SyncLock::take(&dir).ok())
                        .is_none()
                {
                    return Settled::Left;
                }
                match named_items(&dir, &magic) {
                    Ok(named) if named.contains(name) => Settled::Named,
                    Ok(_) if keychain.delete(name).is_ok() => Settled::Gone,
                    _ => Settled::Left,
                }
            };
            let Ok(named) = named_items(&dir, &magic) else {
                return false;
            };
            if let Some(also) = also
                && !named.contains(&also)
            {
                settle(&also);
            }
            let listed = left.read().unwrap_or_default();
            let mut kept = false;
            for name in names
                .into_iter()
                .filter(|name| listed.contains(name) && !named.contains(name))
            {
                match settle(&name) {
                    Settled::Gone => {
                        if left.change(|names| names.retain(|n| *n != name)).is_err() {
                            kept = true;
                        }
                    }
                    Settled::Named => {}
                    Settled::Left => kept = true,
                }
            }
            !kept
        })
        .await
        .unwrap_or(false)
    }

    /// Makes a keychain call on the store's thread, after the calls made before it, waiting no
    /// longer than [`IdentityFile::with_keychain_wait`]: `None` without an answer by then, or
    /// without a keychain. A call not answered in time is still made; it is given whether its
    /// caller still waits for it.
    async fn call<R: Send + 'static>(
        &self,
        call: impl FnOnce(&dyn Keychain, &dyn Fn() -> bool) -> R + Send + 'static,
    ) -> Option<R> {
        let calls = self.calls.get_or_init(|| {
            let keychain = self.keychain.clone()?;
            let (send, calls) = std::sync::mpsc::channel::<Call>();
            std::thread::Builder::new()
                .name("keychain".into())
                .spawn(move || {
                    for call in calls {
                        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| call(&*keychain)));
                    }
                })
                .ok()?;
            Some(send)
        });
        let (answer, answered) = tokio::sync::oneshot::channel();
        calls
            .as_ref()?
            .send(Box::new(move |keychain| {
                let answered = call(keychain, &|| !answer.is_closed());
                let _ = answer.send(answered);
            }))
            .ok()?;
        match tokio::time::timeout(self.wait, answered).await {
            Ok(answer) => answer.ok(),
            Err(_) => {
                tracing::warn!("the keychain did not answer in time");
                None
            }
        }
    }
}

impl CredentialStore for IdentityFile {
    async fn load(&self) -> Result<Option<Identity>, BoxError> {
        Ok(self.read_identity(IDENTITY_FILE).await?)
    }

    async fn store(&self, identity: &Identity) -> Result<(), BoxError> {
        Ok(self.write_identity(IDENTITY_FILE, identity).await?)
    }

    /// Removes the file and any temporary file a write that stopped part-way left beside it,
    /// then the keychain item. On Unix the directory is synced before deleting
    /// the item. A keychain that cannot be asked keeps its item, which holds the
    /// device's secrets, and the removal goes on without it: the item stays on the list, and
    /// [`IdentityFile::keychain_items_left`] tells of it until a later write deletes it.
    async fn remove(&self) -> Result<(), BoxError> {
        Ok(self.remove_identity(IDENTITY_FILE).await?)
    }

    async fn remove_unloaded(
        &self,
    ) -> Result<impl FnOnce() -> Result<(), BoxError> + Send, BoxError> {
        // Leave holds the sync lock. Keep only the public reference, deferring
        // keychain cleanup to remove_next once the uninstall has committed.
        let reference = if self.before_change(IDENTITY_FILE)?.and_then(named).is_some() {
            let bytes = Zeroizing::new(std::fs::read(self.path()).map_err(IdentityError::Io)?);
            if let Err(error) = self.unlink_identity(IDENTITY_FILE) {
                // Directory sync can fail after unlink, before we can return
                // the rollback function to the library.
                if matches!(self.path().try_exists(), Ok(false)) {
                    write_file(&self.dir, IDENTITY_FILE, &bytes).map_err(IdentityError::Io)?;
                }
                return Err(error.into());
            }
            Some(bytes)
        } else {
            self.remove().await?;
            None
        };
        Ok(move || {
            if let Some(bytes) = reference {
                write_file(&self.dir, IDENTITY_FILE, &bytes).map_err(IdentityError::Io)?;
            }
            Ok(())
        })
    }

    /// The identity in [`NEXT_IDENTITY_FILE`]. One that is not one this build reads, or names a
    /// keychain item that is gone or holds something else, is none; one of a later format is
    /// [`IdentityError::Newer`].
    async fn load_next(&self) -> Result<Option<Identity>, BoxError> {
        match self.read_identity(NEXT_IDENTITY_FILE).await {
            Err(IdentityError::Unreadable | IdentityError::UnreadableItem) => Ok(None),
            read => Ok(read?),
        }
    }

    async fn store_next(&self, identity: &Identity) -> Result<(), BoxError> {
        Ok(self.write_identity(NEXT_IDENTITY_FILE, identity).await?)
    }

    /// Removes [`NEXT_IDENTITY_FILE`] as [`CredentialStore::remove`] does the device's own; an
    /// item the device's own file names stays.
    async fn remove_next(&self) -> Result<(), BoxError> {
        Ok(self.remove_identity(NEXT_IDENTITY_FILE).await?)
    }

    /// Renames [`NEXT_IDENTITY_FILE`] over [`IDENTITY_FILE`], then deletes the keychain item the
    /// identity replaced named, as [`IdentityFile::keychain_items_left`] tells. With a keychain,
    /// the rename is made under the lock on [`KEYCHAIN_LOCK_FILE`]: where another process holds
    /// it past the keychain wait, nothing changes ([`IdentityError::KeychainUnavailable`]).
    async fn switch_to_next(&self) -> Result<(), BoxError> {
        Ok(self.switch_identity().await?)
    }

    /// The identity in the file, read without the keychain.
    async fn peek(&self) -> Result<Option<Peeked>, BoxError> {
        Ok(self.peek_file(IDENTITY_FILE)?)
    }

    /// The identity in [`NEXT_IDENTITY_FILE`], read without the keychain; one that is not one
    /// this build reads is none.
    async fn peek_next(&self) -> Result<Option<Peeked>, BoxError> {
        match self.peek_file(NEXT_IDENTITY_FILE) {
            Err(IdentityError::Unreadable) => Ok(None),
            read => Ok(read?),
        }
    }

    /// [`IdentityFile::secrets_in_file`], with a file that cannot be read taken as no.
    async fn secrets_in_file(&self) -> bool {
        IdentityFile::secrets_in_file(self).unwrap_or(false)
    }
}

/// The list of keychain items to delete, [`KEYCHAIN_LEFT_FILE`], changed under a turn of its own,
/// which no keychain call is made in.
#[derive(Clone)]
struct Left {
    dir: PathBuf,
    turn: Arc<Mutex<()>>,
}

impl Left {
    fn read(&self) -> std::io::Result<Vec<String>> {
        match std::fs::read_to_string(self.dir.join(KEYCHAIN_LEFT_FILE)) {
            Ok(text) => Ok(text
                .lines()
                .filter(|line| is_item_name(line))
                .map(str::to_owned)
                .collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    /// Changes the list, and answers what it holds then.
    fn change(&self, change: impl FnOnce(&mut Vec<String>)) -> std::io::Result<Vec<String>> {
        let _turn = self.turn.lock().unwrap_or_else(PoisonError::into_inner);
        let mut before = self.read()?;
        before.sort();
        before.dedup();
        let mut names = before.clone();
        change(&mut names);
        names.sort();
        names.dedup();
        if names == before {
            return Ok(names);
        }
        if names.is_empty() {
            match std::fs::remove_file(self.dir.join(KEYCHAIN_LEFT_FILE)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        } else {
            let mut text = names.join("\n");
            text.push('\n');
            write_file(&self.dir, KEYCHAIN_LEFT_FILE, text.as_bytes())?;
        }
        Ok(names)
    }
}

/// The OS lock on [`KEYCHAIN_LOCK_FILE`], released when dropped and by the OS when the process
/// ends.
struct KeychainLock {
    _file: File,
}

impl KeychainLock {
    /// The lock, or `None` at once where another holds it or it cannot be had.
    fn take(dir: &Path) -> Option<KeychainLock> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(KEYCHAIN_LOCK_FILE))
            .ok()?;
        file.try_lock().ok()?;
        Some(KeychainLock { _file: file })
    }
}

fn read_file(dir: &Path, file: &str, magic: &[u8; 4]) -> Result<Option<Decoded>, IdentityError> {
    let bytes = match std::fs::read(dir.join(file)) {
        Ok(bytes) => Zeroizing::new(bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(IdentityError::Io(e)),
    };
    decode(magic, &bytes).map(Some)
}

fn named(decoded: Decoded) -> Option<String> {
    match decoded.secrets {
        Secrets::InKeychain => Some(item_name(decoded.library, decoded.device)),
        Secrets::Here(_) => None,
    }
}

/// The keychain items the two files name.
#[derive(Default)]
struct Named {
    /// Those a file's secrets are in.
    held: Vec<String>,
    /// Those of a file that holds its secrets itself, which the keychain may have taken late.
    kept: Vec<String>,
}

impl Named {
    fn contains(&self, name: &str) -> bool {
        self.held
            .iter()
            .chain(&self.kept)
            .any(|named| named == name)
    }
}

/// How a deletion went.
enum Settled {
    Gone,
    /// Spared, as a file names the item now.
    Named,
    /// Not made: a lock was held, a file could not be read, or the keychain failed.
    Left,
}

/// The keychain items the two files name; an error where either is there and cannot be read.
fn named_items(dir: &Path, magic: &[u8; 4]) -> Result<Named, IdentityError> {
    let mut named = Named::default();
    for file in [IDENTITY_FILE, NEXT_IDENTITY_FILE] {
        if let Some(decoded) = read_file(dir, file, magic)? {
            let name = item_name(decoded.library, decoded.device);
            match decoded.secrets {
                Secrets::InKeychain => named.held.push(name),
                Secrets::Here(_) => named.kept.push(name),
            }
        }
    }
    Ok(named)
}

fn decode(magic: &[u8; 4], bytes: &[u8]) -> Result<Decoded, IdentityError> {
    use IdentityError::Unreadable;
    let rest = bytes.strip_prefix(&magic[..]).ok_or(Unreadable)?;
    let (&format, rest) = rest.split_first().ok_or(Unreadable)?;
    match format {
        FORMAT => {}
        later if later > FORMAT => return Err(IdentityError::Newer),
        _ => return Err(Unreadable),
    }
    let [purpose, registration, place, create_sent, rest @ ..] = rest else {
        return Err(Unreadable);
    };
    let create_sent = match create_sent {
        0 => false,
        1 => true,
        _ => return Err(Unreadable),
    };
    let purpose = match purpose {
        1 => Purpose::Create,
        2 => Purpose::Join,
        _ => return Err(Unreadable),
    };
    let registration = match registration {
        0 => Registration::Pending,
        1 => Registration::Member,
        2 => Registration::Otherwise,
        _ => return Err(Unreadable),
    };
    let (server, rest) = text(rest).ok_or(Unreadable)?;
    let (library, rest) = rest.split_first_chunk::<16>().ok_or(Unreadable)?;
    let (device, rest) = rest.split_first_chunk::<16>().ok_or(Unreadable)?;
    let (library, device) = (LibraryId(*library), DeviceId(*device));
    let (&linked, rest) = rest.split_first().ok_or(Unreadable)?;
    let linked = match linked {
        0 => None,
        1 => Some(Linked::Open),
        2 => Some(Linked::Granted),
        3 => Some(Linked::Revoked),
        _ => return Err(Unreadable),
    };
    let (link, rest) = match linked {
        None => (None, rest),
        Some(linked) => {
            let (site, rest) = text(rest).ok_or(Unreadable)?;
            (Some((site, linked)), rest)
        }
    };
    let secrets = match place {
        0 => {
            let held = decode_secrets(rest).ok_or(Unreadable)?;
            if held.credentials.library_id() != library || held.credentials.device_id() != device {
                return Err(Unreadable);
            }
            Secrets::Here(Box::new(held))
        }
        1 if rest.is_empty() => Secrets::InKeychain,
        _ => return Err(Unreadable),
    };
    Ok(Decoded {
        purpose,
        registration,
        create_sent,
        server,
        library,
        device,
        link,
        secrets,
    })
}

/// Writes the secrets: whether a grant follows, the grant, and the credentials to the end.
fn encode_secrets(out: &mut Vec<u8>, identity: &Identity) -> Result<(), IdentityError> {
    match identity.link.as_ref().and_then(|link| link.grant.as_ref()) {
        None => out.push(0),
        Some(grant) => {
            let grant = grant.expose().as_bytes();
            let length = u16::try_from(grant.len()).map_err(|_| IdentityError::SiteTooLong)?;
            out.push(1);
            out.extend_from_slice(&length.to_be_bytes());
            out.extend_from_slice(grant);
        }
    }
    out.extend_from_slice(&identity.credentials.to_bytes());
    Ok(())
}

fn decode_secrets(bytes: &[u8]) -> Option<Held> {
    let (&granted, rest) = bytes.split_first()?;
    let (grant, rest) = match granted {
        0 => (None, rest),
        1 => {
            let (length, rest) = rest.split_first_chunk::<2>()?;
            let (grant, rest) = rest.split_at_checked(usize::from(u16::from_be_bytes(*length)))?;
            (
                Some(Grant::new(String::from_utf8(grant.to_vec()).ok()?)),
                rest,
            )
        }
        _ => return None,
    };
    Some(Held {
        credentials: Credentials::from_bytes(rest).ok()?,
        grant,
    })
}

/// The keychain item of one device in one library. Names nothing secret.
fn item_name(library: LibraryId, device: DeviceId) -> String {
    format!("{}.{}", library.to_hex(), device.to_hex())
}

fn is_item_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    bytes.len() == 65
        && bytes.iter().enumerate().all(|(i, b)| {
            if i == 32 {
                *b == b'.'
            } else {
                b.is_ascii_hexdigit()
            }
        })
}

fn text(bytes: &[u8]) -> Option<(String, &[u8])> {
    let (length, rest) = bytes.split_first_chunk::<2>()?;
    let (text, rest) = rest.split_at_checked(usize::from(u16::from_be_bytes(*length)))?;
    Some((String::from_utf8(text.to_vec()).ok()?, rest))
}

/// Replaces the file `name` in `dir` with `bytes`, all or nothing.
fn write_file(dir: &Path, name: &str, bytes: &[u8]) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    remove_temporaries(dir, LEFT_TEMPORARY);
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let (temporary, mut file) = crate::temporary::create(dir, TEMPORARY, &mut options)?;
    let written = (|| {
        #[cfg(unix)]
        file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temporary, dir.join(name))
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written?;
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

/// Removes the temporary files in `dir` older than `age`: a write that stops between writing one
/// and renaming it leaves the secrets in it.
fn remove_temporaries(dir: &Path, age: Duration) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if !crate::temporary::matches(&entry.file_name(), TEMPORARY) {
            continue;
        }
        let old = entry
            .metadata()
            .and_then(|m| m.modified())
            .map(|modified| modified.elapsed().unwrap_or_default() >= age)
            .unwrap_or(true);
        if old {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}
