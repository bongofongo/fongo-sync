//! What syncs and the application tell, kept as notices in the library's database, on testkit's
//! server.

#[path = "../../client/tests/support/held.rs"]
mod held;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use fongo_sync_app::{
    Config, Library, NOTICES_KEPT_PER_KIND, Notice, NoticesError, SyncError, Synced, Told, Unseen,
};
use fongo_sync_client::protocol::api::ErrorCode;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{Credentials, Refusal};
use fongo_sync_testkit::{Endpoint, TestServer, join, new_library};
use held::Held;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field_reporting_conflicts("title"),
    ])
    .unwrap()
}

fn scratch(name: &str) -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("notices-{name}-{}-{call}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn options(path: &Path) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
}

/// One device's library, in a directory of its own.
struct Shelf {
    dir: PathBuf,
    library: Library,
    credentials: Credentials,
}

impl Shelf {
    async fn conn(&self) -> SqliteConnection {
        options(&self.dir.join("library.db"))
            .connect()
            .await
            .unwrap()
    }

    async fn exec(&self, sql: &str) {
        let mut conn = self.conn().await;
        sqlx::query(AssertSqlSafe(sql))
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }

    async fn count(&self, sql: &str) -> i64 {
        let mut conn = self.conn().await;
        let n = sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_one(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        n
    }

    async fn sync(&self, server: &TestServer) -> Result<Synced, SyncError> {
        self.library
            .sync(server, &self.credentials, || server.time(), &mut ())
            .await
    }

    async fn notices(&self) -> Vec<Notice> {
        self.library.notices().await.unwrap()
    }

    async fn unseen(&self) -> usize {
        self.library.unseen().await.unwrap().count
    }
}

async fn open(dir: PathBuf, credentials: Credentials) -> Shelf {
    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir.clone());
    let library = Library::open(config, (), &()).await.unwrap().library;
    Shelf {
        dir,
        library,
        credentials,
    }
}

/// A database with the books table and the kernel installed, opened as a library.
async fn shelf(name: &str, credentials: Credentials) -> Shelf {
    let dir = scratch(name);
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
    sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)")
        .execute(&mut conn)
        .await
        .unwrap();
    Replica::new(registry()).install(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    open(dir, credentials).await
}

/// Two devices of one library, both holding `books` books, synced.
async fn two_shelves(name: &str, books: usize) -> (TestServer, Shelf, Shelf) {
    let server = TestServer::new();
    let a = shelf(&format!("{name}-a"), new_library(&server).await.unwrap()).await;
    a.exec(&format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {books})
         INSERT INTO books (title) SELECT 'Middlemarch ' || i FROM n"
    ))
    .await;
    a.sync(&server).await.unwrap();
    let b = shelf(
        &format!("{name}-b"),
        join(&server, &a.credentials).await.unwrap(),
    )
    .await;
    b.sync(&server).await.unwrap();
    assert_eq!(b.count("SELECT count(*) FROM books").await, books as i64);
    (server, a, b)
}

fn conflicts(notices: &[Notice]) -> usize {
    notices
        .iter()
        .filter(|n| matches!(n.told, Told::Conflict { .. }))
        .count()
}

/// A conflict an apply met is kept with the apply: a round that fails after it, as when the send
/// is refused, loses none, and the round that then succeeds tells it no second time.
#[tokio::test]
async fn an_applys_conflicts_outlive_a_round_that_fails_after_it() {
    let (server, a, b) = two_shelves("kept", 1).await;
    b.exec("UPDATE books SET title = 'Romola'").await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Silas Marner'").await;
    server.refuse_appends(Some(ErrorCode::Internal));
    assert!(a.sync(&server).await.is_err());
    let notices = a.notices().await;
    let [notice] = &notices[..] else {
        panic!("{notices:?}")
    };
    assert!(
        matches!(&notice.told, Told::Conflict { collection, key: Some(_), field, .. }
            if collection == "books" && field == "title"),
        "{notice:?}"
    );
    assert!(!notice.seen);
    server.refuse_appends(None);
    a.sync(&server).await.unwrap();
    assert_eq!(a.notices().await, notices);
}

/// Work a deletion elsewhere took is one notice, which names the row whose values can still be read.
#[tokio::test]
async fn an_edit_lost_to_a_deletion_is_told_once() {
    let (server, a, b) = two_shelves("lost", 2).await;
    a.exec("UPDATE books SET title = 'Silas Marner' WHERE id = 1")
        .await;
    b.exec("DELETE FROM books").await;
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    let [notice] = &notices[..] else {
        panic!("{notices:?}")
    };
    assert!(
        matches!(&notice.told, Told::Conflict { collection, key: None, field, remote_won: true }
            if collection == "books" && field == "$deleted"),
        "{notice:?}"
    );
    let mut db = a.conn().await;
    let gid = notice.conflict_gid(&mut db).await.unwrap().unwrap();
    let held = a.library.replica().merged(&mut db, "books", gid).await;
    assert!(format!("{:?}", held.unwrap()["title"]).contains("Silas Marner"));
    a.sync(&server).await.unwrap();
    assert_eq!(a.notices().await, notices);
}

/// A conflict's entity is looked up in the transaction that reads its row. The lookup dropped as
/// it begins, as by a timeout, leaves that transaction open with what was written in it: a begin of
/// sqlx 0.9's dropped there would end it.
#[tokio::test]
async fn a_lookup_dropped_in_the_applications_transaction_leaves_it_whole() {
    let (server, a, b) = two_shelves("dropped-lookup", 1).await;
    b.exec("UPDATE books SET title = 'Remote'").await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Local'").await;
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    assert_eq!(conflicts(&notices), 1);
    let mut db = a.conn().await;
    let held = Held::new(&mut db, Duration::from_secs(10)).await;
    let mut tx = db.begin().await.unwrap();
    sqlx::query("UPDATE books SET title = 'Mine'")
        .execute(&mut *tx)
        .await
        .unwrap();
    {
        let mut lookup = std::pin::pin!(notices[0].conflict_gid(&mut tx));
        let waits = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(held.poll(lookup.as_mut(), cx).is_pending())
        })
        .await;
        assert!(waits);
    }
    let title = "SELECT title FROM books";
    let written: String = sqlx::query_scalar(title).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(written, "Mine", "the lookup ended the transaction");
    tx.rollback().await.unwrap();
    let left: String = sqlx::query_scalar(title).fetch_one(&mut db).await.unwrap();
    assert_ne!(left, "Mine");
}

#[tokio::test]
async fn a_reused_local_key_keeps_both_books_conflicts() {
    let (server, a, b) = two_shelves("reused-conflict", 1).await;
    b.exec("UPDATE books SET title = 'Remote'").await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Local'").await;
    a.sync(&server).await.unwrap();
    let original = a.notices().await;
    assert_eq!(conflicts(&original), 1);

    a.exec("DELETE FROM books").await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    a.exec("INSERT INTO books(id, title) VALUES (1, 'Replacement')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.exec("UPDATE books SET title = 'Remote replacement'")
        .await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Local replacement'").await;
    server.refuse_appends(Some(ErrorCode::Internal));
    assert!(a.sync(&server).await.is_err());
    let both = a.library.unseen_notices_page(None, 10).await.unwrap();
    assert_eq!(conflicts(&both), 2);
    assert_eq!(both[1], original[0]);
    assert_ne!(both[0].id, both[1].id);
    let mut db = a.conn().await;
    let mut tx = db.begin().await.unwrap();
    let old = both[1].conflict_gid(&mut tx).await.unwrap().unwrap();
    let new = both[0].conflict_gid(&mut tx).await.unwrap().unwrap();
    assert_ne!(old, new);
    let replica = a.library.replica();
    assert_eq!(
        replica.key_for_gid(&mut tx, "books", old).await.unwrap(),
        None
    );
    assert_eq!(
        replica
            .key_for_gid(&mut tx, "books", new)
            .await
            .unwrap()
            .as_deref(),
        Some("[1]")
    );
    tx.commit().await.unwrap();
    a.library.mark_seen_if_unchanged(&original).await.unwrap();
    assert_eq!(original[0].conflict_gid(&mut db).await.unwrap(), Some(old));
    server.refuse_appends(None);
    a.sync(&server).await.unwrap();
    assert_eq!(
        a.library.unseen_notices_page(None, 10).await.unwrap(),
        both[..1]
    );
}

/// A conflict met again on the same field, after the first was seen, is told again, once.
#[tokio::test]
async fn a_conflict_met_again_is_told_again() {
    let (server, a, b) = two_shelves("met-again", 1).await;
    b.exec("UPDATE books SET title = 'Romola'").await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Silas Marner'").await;
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    let [first] = &notices[..] else {
        panic!("{notices:?}")
    };
    a.library.mark_seen(&[first.shown()]).await.unwrap();
    b.exec("UPDATE books SET title = 'Adam Bede'").await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Felix Holt'").await;
    let version = a.library.unseen().await.unwrap().version;
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    let [again] = &notices[..] else {
        panic!("{notices:?}")
    };
    let mut db = a.conn().await;
    assert_eq!(first.conflict_gid(&mut db).await.unwrap(), None);
    assert!(again.conflict_gid(&mut db).await.unwrap().is_some());
    assert_eq!((again.id, &again.told), (first.id, &first.told));
    assert!(!again.seen);
    assert_eq!(again.rev, version + 1, "told once by the sync");
    assert_eq!(a.library.unseen().await.unwrap().version, version + 1);
}

/// A notice marked seen as it was shown, then told again, is unseen: a mark never covers what
/// was told after the listing it came from. Marking all seen up to a telling leaves later ones.
#[tokio::test]
async fn a_notice_told_again_after_it_was_shown_stays_unseen() {
    let server = TestServer::new();
    let a = shelf("again", new_library(&server).await.unwrap()).await;
    let mut changed = a.library.notices_changed();
    let first = a
        .library
        .tell("unwritten", "Middlemarch.md", "the disk is full")
        .await
        .unwrap();
    assert!(changed.has_changed().unwrap());
    assert_eq!(changed.borrow_and_update().count, 1);
    let again = a
        .library
        .tell("unwritten", "Middlemarch.md", "read-only")
        .await
        .unwrap();
    assert_eq!(again.id, first.id);
    assert!(again.rev > first.rev);
    a.library.mark_seen(&[first]).await.unwrap();
    let notices = a.notices().await;
    assert_eq!(notices.len(), 1);
    assert!(!notices[0].seen, "told again since it was shown");
    assert_eq!(
        notices[0].told,
        Told::Application {
            kind: "unwritten".into(),
            key: "Middlemarch.md".into(),
            data: "read-only".into(),
        }
    );
    let version = a.library.unseen().await.unwrap().version;
    a.library.mark_seen(&[again]).await.unwrap();
    assert!(a.notices().await[0].seen);
    assert!(a.library.unseen().await.unwrap().version > version);
    assert_eq!(changed.borrow_and_update().count, 0);
    assert_eq!(a.unseen().await, 0);

    let romola = a
        .library
        .tell("unwritten", "Romola.md", "the disk is full")
        .await
        .unwrap();
    let cover = a.library.tell("declined", "cover", "").await.unwrap();
    a.library.mark_all_seen(romola.rev).await.unwrap();
    let seen: Vec<_> = a
        .notices()
        .await
        .into_iter()
        .map(|n| (n.id, n.seen))
        .collect();
    assert_eq!(
        seen,
        [(cover.id, false), (romola.id, true), (again.id, true)]
    );
}

fn keys(notices: &[Notice], of: &str) -> Vec<String> {
    notices
        .iter()
        .filter_map(|n| match &n.told {
            Told::Application { kind, key, .. } if kind == of => Some(key.clone()),
            _ => None,
        })
        .collect()
}

/// Each kind keeps its newest [`NOTICES_KEPT_PER_KIND`]: past it the oldest seen go first, then
/// the oldest unseen, and other kinds keep theirs.
#[tokio::test]
async fn each_kind_keeps_its_newest_the_seen_going_first() {
    let server = TestServer::new();
    let a = shelf("kept-per-kind", new_library(&server).await.unwrap()).await;
    a.library.tell("other", "", "").await.unwrap();
    let mut shown = Vec::new();
    for i in 0..NOTICES_KEPT_PER_KIND {
        shown.push(a.library.tell("many", &i.to_string(), "").await.unwrap());
    }
    a.library.mark_seen(&shown[100..102]).await.unwrap();
    for i in 0..3 {
        let key = (NOTICES_KEPT_PER_KIND + i).to_string();
        a.library.tell("many", &key, "").await.unwrap();
    }
    let notices = a.notices().await;
    let many = keys(&notices, "many");
    assert_eq!(many.len(), NOTICES_KEPT_PER_KIND);
    for gone in ["100", "101", "0"] {
        assert!(!many.contains(&gone.to_string()), "{gone}");
    }
    for kept in ["1", "99", "102", "202"] {
        assert!(many.contains(&kept.to_string()), "{kept}");
    }
    assert_eq!(keys(&notices, "other"), [""]);
}

/// An unseen conflict is never dropped for the bound: past it, only seen ones go.
#[tokio::test]
async fn an_unseen_conflict_is_never_dropped() {
    let books = NOTICES_KEPT_PER_KIND + 1;
    let (server, a, b) = two_shelves("unseen-conflicts", books).await;
    b.exec("UPDATE books SET title = title || ' (Romola)'")
        .await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = title || ' (Silas Marner)'")
        .await;
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    assert_eq!(conflicts(&notices), books);
    assert!(notices.iter().all(|n| !n.seen));

    a.library.mark_all_seen(notices[0].rev).await.unwrap();
    a.exec("INSERT INTO books (title) VALUES ('Adam Bede')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.exec("UPDATE books SET title = 'Felix Holt' WHERE title = 'Adam Bede'")
        .await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Daniel Deronda' WHERE title = 'Adam Bede'")
        .await;
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    assert_eq!(conflicts(&notices), NOTICES_KEPT_PER_KIND);
    assert_eq!(a.unseen().await, 1);
    assert!(!notices[0].seen, "the newest");
}

/// With one remaining place for a seen conflict, break a shared revision
/// by notice ID. Older unread conflicts still take priority.
#[tokio::test]
async fn retaining_seen_conflicts_fills_only_the_places_left_by_unread_ones() {
    let (server, a, b) = two_shelves("partly-seen", NOTICES_KEPT_PER_KIND + 1).await;
    b.exec("UPDATE books SET title = 'Remote'").await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Local'").await;
    a.sync(&server).await.unwrap();
    let original = a.notices().await;
    assert_eq!(original.len(), NOTICES_KEPT_PER_KIND + 1);
    assert!(original.iter().all(|n| n.rev == original[0].rev));
    a.library
        .mark_seen_if_unchanged(&original[..3])
        .await
        .unwrap();

    // A new book creates a new conflict without retelling an old one.
    a.exec("INSERT INTO books (title) VALUES ('New')").await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.exec("UPDATE books SET title = 'Remote new' WHERE title = 'New'")
        .await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Local new' WHERE title = 'New'")
        .await;
    a.sync(&server).await.unwrap();
    let kept = a.notices().await;
    assert_eq!(kept.len(), NOTICES_KEPT_PER_KIND);
    assert!(!kept[0].seen);
    assert!(kept[1].seen);
    assert_eq!(kept[1].shown(), original[0].shown());
    assert_eq!(kept[2..], original[3..]);
}

/// A row held back for its size is told while it stands, once: told again as it was, a notice
/// seen stays seen; told otherwise, it is unseen again.
#[tokio::test]
async fn a_row_held_back_for_its_size_is_told_once_while_it_stands() {
    let server = TestServer::new();
    let a = shelf("too-large", new_library(&server).await.unwrap()).await;
    server.max_batch_bytes(4096);
    a.sync(&server).await.unwrap();
    a.exec(&format!(
        "INSERT INTO books (title) VALUES ('{}')",
        "M".repeat(10_000)
    ))
    .await;
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    let [notice] = &notices[..] else {
        panic!("{notices:?}")
    };
    let Told::TooLarge {
        collection,
        field,
        bytes,
        max,
        ..
    } = &notice.told
    else {
        panic!("{notice:?}")
    };
    assert_eq!(
        (collection.as_str(), field.as_str(), *max),
        ("books", "title", 4096)
    );
    let bytes = *bytes;
    a.library.mark_seen(&[notice.shown()]).await.unwrap();
    let version = a.library.unseen().await.unwrap().version;
    a.sync(&server).await.unwrap();
    assert_eq!(
        a.library.unseen().await.unwrap(),
        Unseen { version, count: 0 },
        "told again as it was, which changes nothing"
    );
    a.exec(&format!(
        "UPDATE books SET title = '{}'",
        "M".repeat(20_000)
    ))
    .await;
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    assert!(
        matches!(&notices[..], [Notice { told: Told::TooLarge { bytes: more, .. }, seen: false, .. }]
            if *more > bytes),
        "{notices:?}"
    );
}

/// What the last round that succeeded found standing is kept for any process to read.
#[tokio::test]
async fn what_the_last_round_found_is_kept() {
    let server = TestServer::new();
    let a = shelf("found", new_library(&server).await.unwrap()).await;
    assert_eq!(
        a.count("SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name LIKE 'fongo!_app!_%' ESCAPE '!'")
            .await,
        2,
        "laid down by the open"
    );
    assert_eq!(
        a.count("SELECT count(*) FROM sqlite_master WHERE type = 'index' AND name = 'fongo_app_notices_rev' AND tbl_name = 'fongo_app_notices'").await,
        1
    );
    assert_eq!(a.library.found().await.unwrap(), None);
    let before = i64::try_from(server.time()).unwrap();
    a.sync(&server).await.unwrap();
    let after = i64::try_from(server.time()).unwrap();
    let found = a.library.found().await.unwrap().unwrap();
    assert!((before..=after).contains(&found.at), "{found:?}");
    assert!(!found.needs_update && !found.blocked);
    assert_eq!(found.waiting, Some(0));

    // A round saved before the count was introduced still carries its flags.
    a.exec(r#"UPDATE fongo_app_meta SET value='{"at":42,"needs_update":true,"blocked":false}' WHERE key='found'"#).await;
    let old = a.library.found().await.unwrap().unwrap();
    assert_eq!(old.at, 42);
    assert!(old.needs_update && !old.blocked);
    assert_eq!(old.waiting, None);
    assert_eq!((old.more, old.sending_elsewhere), (None, None));
    let id = a.credentials.library_id();
    assert_eq!(old.library, None);
    assert_eq!(a.library.found_for(id).await.unwrap(), None);
    a.sync(&server).await.unwrap();
    let fresh = a.library.found_for(id).await.unwrap().unwrap();
    assert_eq!(fresh.library, Some(id));
    assert_eq!(fresh.waiting, Some(0));
    assert_eq!(
        (fresh.more, fresh.sending_elsewhere),
        (Some(false), Some(false))
    );
}

/// The upload commits before the last report is saved. A failed save must
/// surface, and the next sync must pick up without sending the book twice.
#[tokio::test]
async fn a_round_cannot_claim_success_with_a_stale_report() {
    let server = TestServer::new();
    let a = shelf("failed-report", new_library(&server).await.unwrap()).await;
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.exec(
        "CREATE TRIGGER reject_report BEFORE INSERT ON fongo_app_meta
            WHEN NEW.key = 'found' BEGIN SELECT RAISE(ABORT, 'report failed'); END",
    )
    .await;
    let error = a.sync(&server).await.unwrap_err();
    assert!(
        matches!(&error, SyncError::Report(NoticesError::Database(e))
        if e.to_string().contains("report failed")),
        "{error:?}"
    );
    assert_eq!(a.library.found().await.unwrap(), None);

    a.exec("DROP TRIGGER reject_report").await;
    assert_eq!(a.sync(&server).await.unwrap().sent(), 0);
    assert!(a.library.found().await.unwrap().is_some());
    let b = shelf(
        "after-failed-report",
        join(&server, &a.credentials).await.unwrap(),
    )
    .await;
    b.sync(&server).await.unwrap();
    assert_eq!(b.count("SELECT count(*) FROM books").await, 1);
}

/// An envelope damaged on the server is never read again, so what is told of it is kept with the
/// cursor past it: it outlives a round whose send is refused and a report that could not be saved,
/// is there after a restart, and once seen is not told again.
#[tokio::test]
async fn a_damaged_envelope_is_told_once_whatever_the_round_and_the_restart_after_it_do() {
    let (server, a, b) = two_shelves("refused", 1).await;
    let mut damaged = server.envelopes()[0].clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    server.append_raw(&damaged);
    let told = Told::Refused {
        seq: 2,
        device: Some(a.credentials.device_id()),
        why: Refusal::BadSignature,
    };
    b.exec("INSERT INTO books (title) VALUES ('Romola')").await;
    server.refuse_appends(Some(ErrorCode::NotEntitled));
    assert!(b.sync(&server).await.is_err());
    let reopened = open(b.dir.clone(), b.credentials.clone()).await;
    let [notice] = &reopened.notices().await[..] else {
        panic!("{:?}", reopened.notices().await);
    };
    assert_eq!((&notice.told, notice.seen), (&told, false));
    assert_eq!(reopened.unseen().await, 1);

    reopened.library.mark_seen(&[notice.shown()]).await.unwrap();
    server.refuse_appends(None);
    // The round that succeeds reports the refusal, but has nothing new to tell.
    let synced = reopened.sync(&server).await.unwrap();
    assert_eq!(synced.last().unwrap().refused_total, 1);
    reopened.sync(&server).await.unwrap();
    let after = reopened.notices().await;
    assert_eq!(after.len(), 1);
    assert_eq!((after[0].shown(), after[0].seen), (notice.shown(), true));

    // Another is told though the round's report is lost after the client gave it.
    server.append_raw(b"\x01junk");
    reopened
        .exec(
            "CREATE TRIGGER reject_report BEFORE UPDATE ON fongo_app_meta
             WHEN NEW.key = 'found' BEGIN SELECT RAISE(ABORT, 'report failed'); END",
        )
        .await;
    let failed = reopened.sync(&server).await;
    assert!(matches!(failed, Err(SyncError::Report(_))), "{failed:?}");
    let unread = reopened.library.unseen_notices_page(None, 9).await.unwrap();
    assert!(
        matches!(
            &unread[..],
            [Notice {
                told: Told::Refused {
                    seq: 4,
                    device: None,
                    why: Refusal::Malformed
                },
                ..
            }]
        ),
        "{unread:?}"
    );
}

/// A copy of this database syncing as this device is told.
#[tokio::test]
async fn a_copy_syncing_as_this_device_is_told() {
    let server = TestServer::new();
    let a = shelf("copied", new_library(&server).await.unwrap()).await;
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    let dir = scratch("copied-copy");
    std::fs::copy(a.dir.join("library.db"), dir.join("library.db")).unwrap();
    let copy = open(dir, a.credentials.clone()).await;
    copy.exec("UPDATE books SET title = 'Romola'").await;
    copy.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    let notices = a.notices().await;
    assert!(
        notices
            .iter()
            .any(|n| matches!(n.told, Told::Copied { here: true, .. })),
        "{notices:?}"
    );
}

/// Notices a newer build laid down are neither read nor changed, and syncs go on telling nothing.
#[tokio::test]
async fn notices_a_newer_build_laid_down_are_left_alone() {
    let server = TestServer::new();
    let a = shelf("newer", new_library(&server).await.unwrap()).await;
    server.max_batch_bytes(4096);
    a.sync(&server).await.unwrap();
    let told = a
        .library
        .tell("unwritten", "Middlemarch.md", "")
        .await
        .unwrap();
    a.exec("UPDATE fongo_app_meta SET value = 2 WHERE key = 'notices_layout'")
        .await;
    let newer = |e: NoticesError| matches!(e, NoticesError::Newer { found: 2 });
    assert!(newer(a.library.notices().await.unwrap_err()));
    assert!(newer(a.library.notices_page(None, 10).await.unwrap_err()));
    assert!(newer(
        a.library
            .tell("unwritten", "Romola.md", "")
            .await
            .unwrap_err()
    ));
    assert!(newer(a.library.mark_seen(&[told]).await.unwrap_err()));
    assert!(newer(a.library.unseen().await.unwrap_err()));
    a.exec(&format!(
        "INSERT INTO books (title) VALUES ('{}')",
        "M".repeat(10_000)
    ))
    .await;
    a.sync(&server).await.unwrap();
    assert_eq!(a.count("SELECT count(*) FROM fongo_app_notices").await, 1);
    assert_eq!(
        a.count("SELECT seen FROM fongo_app_notices").await,
        0,
        "nothing marked"
    );
}

/// A leave forgets every notice and keeps the last telling's number, so that one told after it
/// takes a later one, and a mark made before the leave, of one notice or of all up to a telling,
/// marks none told after it.
#[tokio::test]
async fn a_mark_made_before_a_leave_marks_nothing_told_after_it() {
    let server = TestServer::new();
    let a = shelf("leave-marks", new_library(&server).await.unwrap()).await;
    for i in 0..5 {
        a.library
            .tell("shelf", &format!("before {i}"), "Middlemarch")
            .await
            .unwrap();
    }
    let before = a.notices().await;
    let up_to = before.iter().map(|n| n.rev).max().unwrap();
    let first = before.iter().min_by_key(|n| n.id).unwrap().shown();
    a.library
        .leave_and_discard(&fongo_sync_app::IdentityFile::new(&a.dir))
        .await
        .unwrap();
    assert!(a.notices().await.is_empty());
    for i in 0..3 {
        a.library
            .tell("shelf", &format!("after {i}"), "Middlemarch")
            .await
            .unwrap();
    }
    let after = a.notices().await;
    assert!(after.iter().all(|n| n.rev > up_to), "{after:?}");
    a.library.mark_seen(&[first]).await.unwrap();
    a.library.mark_all_seen(up_to).await.unwrap();
    assert_eq!(a.unseen().await, 3);
}

/// A notice of a kind this build does not know, as a newer one tells in the same layout, may tell
/// what is told nowhere else: unseen, it holds a leave back. The kinds that say how things stand
/// do not.
#[tokio::test]
async fn an_unseen_notice_of_a_kind_not_known_holds_a_leave_back() {
    let server = TestServer::new();
    let a = shelf("leave-unknown", new_library(&server).await.unwrap()).await;
    let store = fongo_sync_app::IdentityFile::new(&a.dir);
    let leave = || a.library.leave(&server, &store, &(), || server.time());
    leave().await.unwrap();
    for (kind, holds) in [
        ("x", true),
        ("held", false),
        ("too_large", false),
        ("unsendable", false),
        ("copied", false),
        ("files_failed", false),
        ("secrets_in_file", false),
    ] {
        let shown = a.library.tell("import", "1", "half").await.unwrap();
        a.exec(&format!(
            "UPDATE fongo_app_notices SET kind = '{kind}', data = '{{\"{kind}\":null}}'"
        ))
        .await;
        if holds {
            let left = leave().await;
            assert!(
                matches!(
                    left,
                    Err(fongo_sync_app::MembershipError::WouldLose { notices: 1, .. })
                ),
                "{kind}: {left:?}"
            );
            assert_eq!(a.count("SELECT count(*) FROM fongo_app_notices").await, 1);
            a.library.mark_seen(&[shown]).await.unwrap();
        }
        leave().await.unwrap_or_else(|e| panic!("{kind}: {e:?}"));
        let tables = "SELECT count(*) FROM sqlite_master WHERE name = 'fongo_app_notices'";
        assert_eq!(a.count(tables).await, 0, "{kind}");
    }
}

/// A leave while another connection tells drops the notices in one transaction with what it
/// keeps of their numbering: each telling lands wholly before it or wholly after, and the
/// numbering goes on across it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leave_while_another_connection_tells_keeps_the_numbering() {
    let server = TestServer::new();
    let a = shelf("leave-mid-tell", new_library(&server).await.unwrap()).await;
    let teller = a.library.clone();
    let telling = tokio::spawn(async move {
        for i in 0..300 {
            teller
                .tell("shelf", &format!("telling {i}"), "Middlemarch")
                .await
                .unwrap();
        }
    });
    while a.library.notices().await.unwrap().len() < 60 {
        tokio::task::yield_now().await;
    }
    a.library
        .leave_and_discard(&fongo_sync_app::IdentityFile::new(&a.dir))
        .await
        .unwrap();
    telling.await.unwrap();
    let kept = a.notices().await;
    let mut revs: Vec<i64> = kept.iter().map(|n| n.rev).collect();
    revs.sort_unstable();
    revs.dedup();
    assert_eq!(revs.len(), kept.len(), "each telling its own number");
    let version = a
        .count("SELECT value FROM fongo_app_meta WHERE key = 'notices_version'")
        .await;
    assert_eq!(revs.last().copied(), Some(version));
    assert_eq!(
        a.count(
            "SELECT count(*) FROM sqlite_master \
             WHERE name IN ('fongo_app_notices', 'fongo_app_meta')"
        )
        .await,
        2
    );
}

/// A background writer adds one unseen notice at each revision. Even a
/// separate opening must always read the count and revision from one commit.
#[tokio::test]
async fn the_unseen_count_and_revision_are_one_snapshot() {
    let server = TestServer::new();
    let a = shelf("notice-snapshot", new_library(&server).await.unwrap()).await;
    let b = open(a.dir.clone(), a.credentials.clone()).await;
    let write = async {
        for i in 0..80 {
            a.library
                .tell("shelf", &i.to_string(), "new")
                .await
                .unwrap();
        }
    };
    let read = async {
        for _ in 0..240 {
            let unseen = b.library.unseen().await.unwrap();
            assert_eq!(unseen.version, unseen.count as i64, "{unseen:?}");
        }
    };
    tokio::join!(write, read);
    assert_eq!(b.unseen().await, 80);
}

/// Leave keeps the counter even though it drops the notice rows. An app
/// watching the count must see the same revision as an app that reopens.
#[tokio::test]
async fn notice_revisions_survive_leaving_reopening_and_joining_again() {
    let server = TestServer::new();
    let a = shelf("leave-rejoin", new_library(&server).await.unwrap()).await;
    let store = fongo_sync_app::IdentityFile::new(&a.dir)
        .with_keychain(std::sync::Arc::new(fongo_sync_app::MemoryKeychain::new()));
    let old = a.library.tell("shelf", "book", "first").await.unwrap();
    a.library.mark_seen(&[old]).await.unwrap();
    let before = a.library.unseen().await.unwrap();
    assert!(before.version > old.rev);
    let changes = a.library.notices_changed();
    a.library.leave_and_discard(&store).await.unwrap();
    assert_eq!(*changes.borrow(), before);
    let reopened = open(a.dir.clone(), a.credentials.clone()).await;
    assert_eq!(reopened.library.unseen().await.unwrap(), before);
    assert!(reopened.notices().await.is_empty());
    assert_eq!(
        reopened
            .count("SELECT count(*) FROM sqlite_master WHERE name='fongo_app_notices'")
            .await,
        0
    );
    reopened
        .library
        .join(
            &server,
            "https://sync.example.org",
            &store,
            &a.credentials.recovery_code(),
            || server.time(),
        )
        .await
        .unwrap();
    assert_eq!(reopened.library.unseen().await.unwrap(), before);
    let new = reopened
        .library
        .tell("shelf", "book", "second")
        .await
        .unwrap();
    assert_eq!(new.id, old.id);
    assert!(new.rev > before.version);
    reopened.library.mark_seen(&[old]).await.unwrap();
    reopened
        .library
        .mark_all_seen(before.version)
        .await
        .unwrap();
    assert_eq!(
        reopened.library.unseen().await.unwrap(),
        Unseen {
            version: new.rev,
            count: 1
        }
    );
}

/// A later build can store notices elsewhere and give the counter another
/// representation. Only its layout number is ours to interpret.
#[tokio::test]
async fn an_older_open_leaves_a_newer_notice_layout_alone() {
    let server = TestServer::new();
    let a = shelf("newer-meta", new_library(&server).await.unwrap()).await;
    a.exec("UPDATE fongo_app_meta SET value = 2 WHERE key = 'notices_layout'")
        .await;
    a.exec("UPDATE fongo_app_meta SET value = 'future' WHERE key = 'notices_version'")
        .await;
    a.exec("DROP TABLE fongo_app_notices").await;
    let b = open(a.dir.clone(), a.credentials.clone()).await;
    b.sync(&server).await.unwrap();
    assert_eq!(
        b.count("SELECT count(*) FROM sqlite_master WHERE name = 'fongo_app_notices'")
            .await,
        0
    );
    assert!(matches!(
        b.library.unseen().await,
        Err(NoticesError::Newer { found: 2 })
    ));
    assert!(matches!(
        b.library.tell("shelf", "book", "").await,
        Err(NoticesError::Newer { found: 2 })
    ));
    assert_eq!(
        b.count("SELECT count(*) FROM fongo_app_meta WHERE key = 'found'")
            .await,
        0
    );
    assert_eq!(
        b.count(
            "SELECT count(*) FROM fongo_app_meta WHERE key = 'notices_version' AND value = 'future'"
        )
        .await,
        1
    );
}

/// An exhausted counter must not wrap, reuse a revision or commit part of a mark.
#[tokio::test]
async fn an_exhausted_notice_revision_leaves_the_last_notice_intact() {
    let server = TestServer::new();
    let a = shelf("notice-limit", new_library(&server).await.unwrap()).await;
    a.exec("UPDATE fongo_app_meta SET value = 9223372036854775806 WHERE key = 'notices_version'")
        .await;
    let last = a.library.tell("shelf", "book", "original").await.unwrap();
    assert_eq!(last.rev, i64::MAX);
    let before = a.notices().await;
    let exhausted = |e| matches!(e, NoticesError::RevisionExhausted);
    assert!(exhausted(a.library.mark_seen(&[last]).await.unwrap_err()));
    assert!(exhausted(
        a.library.mark_all_seen(last.rev).await.unwrap_err()
    ));
    assert!(exhausted(
        a.library
            .tell("shelf", "book", "changed")
            .await
            .unwrap_err()
    ));
    assert_eq!(a.notices().await, before);
    assert_eq!(
        a.library.unseen().await.unwrap(),
        Unseen {
            version: i64::MAX,
            count: 1
        }
    );
    a.library.mark_seen(&[]).await.unwrap();
}

/// Local collection commits even when the device cannot reach the server.
/// Both reasons for holding a row must be visible without a successful sync.
#[tokio::test]
async fn offline_collection_keeps_notices_for_rows_it_cannot_send() {
    let server = TestServer::new();
    server.max_batch_bytes(4096);
    for interrupted in [false, true] {
        let a = shelf("offline-collection", new_library(&server).await.unwrap()).await;
        a.sync(&server).await.unwrap();
        let changed = a.library.notices_changed();
        if interrupted {
            a.library
                .replica()
                .suspend(&mut a.conn().await)
                .await
                .unwrap();
        }
        a.exec("INSERT INTO books (title) VALUES (hex(zeroblob(5000))), (CAST(x'ff' AS TEXT))")
            .await;
        if interrupted {
            server.unreachable_at(fongo_sync_testkit::Endpoint::Capabilities, 1);
            assert!(matches!(a.sync(&server).await, Err(SyncError::Client(_))));
        } else {
            let requests = server.requests();
            a.library.settle().await.unwrap();
            assert_eq!(server.requests(), requests);
        }
        let notices = a.notices().await;
        assert_eq!(notices.len(), 2, "interrupted={interrupted}: {notices:?}");
        assert!(
            notices
                .iter()
                .any(|n| matches!(&n.told, Told::TooLarge { key, max: 4096, .. } if key == "[1]"))
        );
        assert!(
            notices
                .iter()
                .any(|n| matches!(&n.told, Told::Unsendable { key, .. } if key == "[2]"))
        );
        assert_eq!(changed.borrow().count, 2);
        a.library.mark_all_seen(notices[0].rev).await.unwrap();
        let seen = a.library.unseen().await.unwrap();
        a.sync(&server).await.unwrap();
        assert_eq!(a.library.unseen().await.unwrap(), seen);
        assert_eq!(seen.count, 0);
    }
}

#[tokio::test]
async fn rescan_publishes_warnings_only_after_the_recovered_edits_commit() {
    use fongo_sync_app::{Due, Scheduler};
    let server = TestServer::new();
    let a = shelf("rescan-warnings", new_library(&server).await.unwrap()).await;
    let id = a.credentials.library_id();
    let scheduler = Scheduler::new(&a.dir, id, "1.0").with_clock(|| 1_700_000_000_000);
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    scheduler
        .sync_if_due(&mut conn, replica, async |_| a.sync(&server).await)
        .await
        .unwrap();
    let changed = a.library.notices_changed();
    let requests = server.requests();
    a.exec("INSERT INTO books (title) VALUES ('Romola'), (CAST(x'ff' AS TEXT))")
        .await;
    a.exec(
        "CREATE TRIGGER refuse_notice BEFORE INSERT ON fongo_app_notices
            BEGIN SELECT RAISE(ABORT, 'cannot store the warning'); END",
    )
    .await;
    let result = a
        .library
        .rescan(id, || server.time(), Some(&scheduler))
        .await;
    assert!(matches!(result, Err(SyncError::Prepare(_))), "{result:?}");
    assert!(
        replica
            .outbox(&mut conn, 100)
            .await
            .unwrap()
            .changes
            .is_empty()
    );
    assert!(!changed.has_changed().unwrap());
    assert_eq!(
        scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::LocalChanges)
    );
    a.exec("DROP TRIGGER refuse_notice").await;
    let report = a
        .library
        .rescan(id, || server.time(), Some(&scheduler))
        .await
        .unwrap();
    assert_eq!(report.unsendable.len(), 1);
    assert!(report.produced > 0);
    assert_eq!(changed.borrow().count, 1);
    assert_eq!(
        scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::Notified)
    );
    assert_eq!(server.requests(), requests);
    let reopened = open(a.dir.clone(), a.credentials.clone()).await;
    assert_eq!(reopened.notices().await, a.notices().await);
    assert_eq!(reopened.unseen().await, 1);
}

/// A failed warning write must roll back even the sendable changes in
/// that collection step. Retrying after the failure keeps both results.
#[tokio::test]
async fn an_offline_collection_and_its_warnings_commit_together() {
    use fongo_sync_app::Problem;

    let server = TestServer::new();
    let a = shelf("offline-rollback", new_library(&server).await.unwrap()).await;
    a.exec("INSERT INTO books (title) VALUES ('Romola'), (CAST(x'ff' AS TEXT))")
        .await;
    a.exec(
        "CREATE TRIGGER refuse_notice BEFORE INSERT ON fongo_app_notices
            BEGIN SELECT RAISE(ABORT, 'cannot store the warning'); END",
    )
    .await;
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    let changed = a.library.notices_changed();
    let failed = a.library.settle().await;
    assert!(matches!(failed, Err(Problem::Database(_))), "{failed:?}");
    assert!(
        replica
            .outbox(&mut conn, 100)
            .await
            .unwrap()
            .changes
            .is_empty()
    );
    assert_eq!(replica.uncollected_rows(&mut conn, 100).await.unwrap(), 2);
    assert!(a.notices().await.is_empty());
    assert!(!changed.has_changed().unwrap());

    a.exec("DROP TRIGGER refuse_notice").await;
    a.library.settle().await.unwrap();
    assert!(
        !replica
            .outbox(&mut conn, 100)
            .await
            .unwrap()
            .changes
            .is_empty()
    );
    assert_eq!(changed.borrow().count, 1);
    let reopened = open(a.dir.clone(), a.credentials.clone()).await;
    assert_eq!(reopened.notices().await, a.notices().await);
    assert_eq!(reopened.unseen().await, 1);
}

/// The first badge a window displays comes from the database, before it
/// requests a refresh or runs a sync. An unchanged refresh sends no event.
#[tokio::test]
async fn a_new_notice_watcher_starts_with_the_reopened_count() {
    let server = TestServer::new();
    let a = shelf("initial-badge", new_library(&server).await.unwrap()).await;
    let old = a.library.tell("book", "first", "read").await.unwrap();
    a.library.tell("book", "second", "unread").await.unwrap();
    a.library.mark_seen(&[old]).await.unwrap();
    let expected = a.library.unseen().await.unwrap();
    assert_eq!(expected.count, 1);

    let b = open(a.dir.clone(), a.credentials.clone()).await;
    let watcher = b.library.notices_changed();
    assert_eq!(*watcher.borrow(), expected);
    assert_eq!(b.library.unseen().await.unwrap(), expected);
    assert!(!watcher.has_changed().unwrap());

    b.library
        .leave_and_discard(&fongo_sync_app::IdentityFile::new(&b.dir))
        .await
        .unwrap();
    let c = open(a.dir.clone(), a.credentials.clone()).await;
    assert_eq!(
        *c.library.notices_changed().borrow(),
        Unseen {
            version: expected.version,
            count: 0
        }
    );
}

async fn grouped_shelf(name: &str, credentials: Credentials) -> Shelf {
    let dir = scratch(name);
    let database = options(&dir.join("library.db"));
    let mut conn = database.connect().await.unwrap();
    sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, source TEXT)")
        .execute(&mut conn)
        .await
        .unwrap();
    let registry = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field_reporting_conflicts("title")
            .field("source")
            .together(&["title", "source"]),
    ])
    .unwrap();
    Replica::new(registry.clone())
        .install(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let mut config = Config::new(database, registry);
    config.state_dir = Some(dir.clone());
    let library = Library::open(config, (), &()).await.unwrap().library;
    Shelf {
        dir,
        library,
        credentials,
    }
}

#[tokio::test]
async fn a_conflict_on_fields_written_together_is_one_notice_even_if_sending_fails() {
    for replay in [false, true] {
        grouped_conflict(replay).await;
    }
}

async fn grouped_conflict(replay: bool) {
    struct Replay(bool);
    impl fongo_sync_client::Apply for Replay {
        fn keeps_conflicts(&self) -> bool {
            self.0
        }
    }

    let server = TestServer::new();
    let a = grouped_shelf("group-a", new_library(&server).await.unwrap()).await;
    let b = grouped_shelf("group-b", join(&server, &a.credentials).await.unwrap()).await;
    a.exec("INSERT INTO books VALUES (1, 'Middlemarch', 'shelf')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.exec("UPDATE books SET title = 'Romola', source = 'publisher'")
        .await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Silas Marner', source = 'reader'")
        .await;
    server.refuse_appends(Some(ErrorCode::Internal));
    assert!(
        a.library
            .sync(
                &server,
                &a.credentials,
                || server.time(),
                &mut Replay(replay)
            )
            .await
            .is_err()
    );
    let notices = a.notices().await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(
        matches!(&notices[0].told, Told::SetConflict { collection, key: Some(key), fields, .. }
        if collection == "books" && key == "[1]" && fields == &["title", "source"])
    );
    let Told::SetConflict { gid, .. } = notices[0].told else {
        unreachable!()
    };
    assert_eq!(
        notices[0].conflict_gid(&mut a.conn().await).await.unwrap(),
        Some(gid)
    );
    // The original layout-one reader recognizes a field conflict and
    // ignores extra JSON fields. It must have something to show too.
    #[derive(serde::Deserialize)]
    #[serde(tag = "told", rename_all = "snake_case")]
    enum OldNotice {
        Conflict {
            collection: String,
            key: Option<String>,
            field: String,
            remote_won: bool,
        },
    }
    let data: String = sqlx::query_scalar("SELECT data FROM fongo_app_notices")
        .fetch_one(&mut a.conn().await)
        .await
        .unwrap();
    let OldNotice::Conflict {
        collection,
        key,
        field,
        remote_won,
    } = serde_json::from_str(&data).unwrap();
    assert_eq!(collection, "books");
    assert_eq!(key.as_deref(), Some("[1]"));
    assert_eq!(field, "title");
    assert!(
        matches!(notices[0].told, Told::SetConflict { remote_won: won, .. } if won == remote_won)
    );
    assert_eq!(a.unseen().await, 1);
    a.library.mark_seen(&[notices[0].shown()]).await.unwrap();
    if replay {
        // The previous local format used a standalone set_conflict tag.
        a.exec(
            "UPDATE fongo_app_notices SET data = json_remove(json_set(data,
            '$.told', 'set_conflict', '$.gid', json_extract(data, '$.set.gid'),
            '$.fields', json_extract(data, '$.set.fields')), '$.field', '$.set')",
        )
        .await;
        assert_eq!(a.notices().await[0].told, notices[0].told);
    }
    server.refuse_appends(None);
    let retried = a.sync(&server).await.unwrap();
    assert_eq!(
        retried.last().unwrap().applied.conflicts.len(),
        usize::from(replay)
    );
    assert_eq!(a.unseen().await, 0);
    assert_eq!(a.notices().await[0].shown(), notices[0].shown());

    // A fresh conflict retells the set once, even though the round also
    // reports it. An acknowledgement from the old listing is now stale.
    b.sync(&server).await.unwrap();
    b.exec("UPDATE books SET title = 'Adam Bede'").await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Felix Holt'").await;
    let before = a.library.unseen().await.unwrap().version;
    let synced = a.sync(&server).await.unwrap();
    let [set] = synced.last().unwrap().applied.set_conflicts.as_slice() else {
        panic!("{synced:?}");
    };
    a.library.mark_seen(&[notices[0].shown()]).await.unwrap();
    let again = a.notices().await;
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].id, notices[0].id);
    assert_eq!(again[0].rev, before + 1);
    assert!(!again[0].seen);
    assert_eq!(
        again[0].told,
        Told::SetConflict {
            collection: set.collection.clone(),
            gid: set.gid,
            key: set.key.clone(),
            fields: vec!["title".into(), "source".into()],
            remote_won: set.remote_won,
        }
    );

    // A device with an earlier registry writes only the title. This
    // conflict must still be told even when the earlier set is seen.
    a.library.mark_seen(&[again[0].shown()]).await.unwrap();
    let older = shelf("group-older", join(&server, &a.credentials).await.unwrap()).await;
    older.sync(&server).await.unwrap();
    older
        .exec("UPDATE books SET title = 'Daniel Deronda'")
        .await;
    older.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'The Mill on the Floss'")
        .await;
    let partial = a.sync(&server).await.unwrap();
    let applied = &partial.last().unwrap().applied;
    assert_eq!(applied.conflicts.len(), 1);
    assert!(applied.set_conflicts.is_empty());
    let listing = a.notices().await;
    assert_eq!(listing.len(), 2);
    assert!(matches!(&listing[0].told, Told::Conflict { field, .. } if field == "title"));
    assert!(!listing[0].seen && listing[1].seen);
}

/// A newer app can add notices within layout one. An older window can
/// acknowledge its whole listing without dismissing anything it cannot show.
#[tokio::test]
async fn unknown_notices_stay_unread_for_the_build_that_understands_them() {
    let server = TestServer::new();
    let a = shelf("future-tellings", new_library(&server).await.unwrap()).await;
    a.library.tell("shelf", "one", "visible").await.unwrap();
    a.exec(r#"INSERT INTO fongo_app_notices (kind, key, rev, at, data) VALUES
       ('future', 'one', 1, 0, '{"told":"future"}'),
       ('unsendable', 'two', 1, 0, '{"told":"unsendable","collection":"books","key":"[2]","key_bytes":"32","why":"new_reason"}')"#).await;
    let latest = a.library.tell("shelf", "two", "visible").await.unwrap();
    let opened = open(a.dir.clone(), a.credentials.clone()).await;
    let badge = opened.library.notices_changed();
    assert_eq!(opened.notices().await.len(), 2);
    assert_eq!(badge.borrow().count, 2);
    opened.library.mark_all_seen(latest.rev).await.unwrap();
    assert_eq!(opened.unseen().await, 0);
    assert!(opened.notices().await.iter().all(|n| n.seen));
    assert_eq!(
        opened
            .count("SELECT count(*) FROM fongo_app_notices WHERE seen < rev")
            .await,
        2
    );
    let after = *badge.borrow();
    opened.library.mark_all_seen(latest.rev).await.unwrap();
    assert_eq!(*badge.borrow(), after);
}

#[tokio::test]
async fn reopening_an_older_layout_one_database_indexes_existing_notices() {
    let server = TestServer::new();
    let a = shelf("notice-index", new_library(&server).await.unwrap()).await;
    a.library.tell("shelf", "one", "pending").await.unwrap();
    a.exec("DROP INDEX fongo_app_notices_rev").await;
    a.exec("DROP INDEX fongo_app_seen_conflicts").await;
    a.exec("DROP INDEX fongo_app_unread").await;
    a.exec("DROP INDEX fongo_app_unread_rev").await;
    let original = a.notices().await;
    let reopened = open(a.dir, a.credentials).await;
    assert_eq!(
        reopened.library.notices_page(None, 1).await.unwrap(),
        original
    );
    assert_eq!(
        reopened
            .count(
                "SELECT count(*) FROM pragma_index_info('fongo_app_notices_rev') WHERE name = 'rev'"
            )
            .await,
        1
    );
    assert_eq!(
        reopened
            .count(
                "SELECT count(*) FROM pragma_index_list('fongo_app_notices')
                         WHERE name = 'fongo_app_seen_conflicts' AND partial = 1"
            )
            .await,
        1
    );
    assert_eq!(
        reopened
            .count(
                "SELECT count(*) FROM pragma_index_list('fongo_app_notices')
            WHERE name = 'fongo_app_unread' AND partial = 1"
            )
            .await,
        1
    );
    assert_eq!(
        reopened
            .count(
                "SELECT count(*) FROM pragma_index_list('fongo_app_notices')
                         WHERE name = 'fongo_app_unread_rev' AND partial = 1"
            )
            .await,
        1
    );
    assert_eq!(
        reopened.library.unseen_notices_page(None, 1).await.unwrap(),
        original
    );
    assert_eq!(reopened.unseen().await, 1);
    reopened
        .library
        .mark_seen_if_unchanged(&original)
        .await
        .unwrap();
    assert_eq!(reopened.unseen().await, 0);
    reopened
        .library
        .tell("shelf", "one", "updated")
        .await
        .unwrap();
    assert_eq!(reopened.unseen().await, 1);
}

#[tokio::test]
async fn unseen_pages_follow_shared_revision_conflicts_across_windows_and_reopen() {
    let (server, a, b) = two_shelves("unseen-pages", 6).await;
    b.exec("UPDATE books SET title = 'Remote'").await;
    b.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Local'").await;
    a.sync(&server).await.unwrap();
    let all = a.notices().await;
    assert_eq!(conflicts(&all), 6);
    assert!(all.iter().all(|n| n.rev == all[0].rev));
    let before = a.library.unseen().await.unwrap();
    assert!(
        a.library
            .unseen_notices_page(None, 0)
            .await
            .unwrap()
            .is_empty()
    );
    let first = a.library.unseen_notices_page(None, 2).await.unwrap();
    assert_eq!(first, all[..2]);
    assert_eq!(a.library.unseen().await.unwrap(), before);
    let cursor = first[1].shown();
    a.library.mark_seen_if_unchanged(&first).await.unwrap();

    // The cursor itself has left the unread list. A second window also
    // acknowledges an older entry and adds a notice above the cursor.
    let other = open(a.dir.clone(), a.credentials.clone()).await;
    other.library.mark_seen(&[all[3].shown()]).await.unwrap();
    let added = other.library.tell("shelf", "new", "pending").await.unwrap();
    let next = a
        .library
        .unseen_notices_page(Some(cursor), 2)
        .await
        .unwrap();
    assert_eq!(next, [all[2].clone(), all[4].clone()]);
    let last = a
        .library
        .unseen_notices_page(Some(next[1].shown()), 2)
        .await
        .unwrap();
    assert_eq!(last, all[5..]);
    let reopened = open(a.dir, a.credentials).await;
    let fresh = reopened
        .library
        .unseen_notices_page(None, 10)
        .await
        .unwrap();
    assert_eq!(fresh.len(), reopened.unseen().await);
    assert_eq!(fresh[0].shown(), added);
    assert_eq!(fresh[1..], [next, last].concat());
}

#[tokio::test]
async fn notice_pages_keep_their_position_when_another_window_retells_a_notice() {
    let server = TestServer::new();
    let a = shelf("notice-pages", new_library(&server).await.unwrap()).await;
    for key in ["oldest", "middle", "newest"] {
        a.library.tell("shelf", key, "original").await.unwrap();
    }
    let original = a.notices().await;
    assert!(a.library.notices_page(None, 0).await.unwrap().is_empty());
    let first = a.library.notices_page(None, 1).await.unwrap();
    assert_eq!(first, original[..1]);
    let other = open(a.dir.clone(), a.credentials.clone()).await;
    other
        .library
        .tell("shelf", "middle", "updated")
        .await
        .unwrap();
    other.library.tell("shelf", "added", "new").await.unwrap();
    let rest = a
        .library
        .notices_page(Some(first[0].shown()), 2)
        .await
        .unwrap();
    assert_eq!(rest, original[2..]);
    let fresh = a.library.notices_page(None, 2).await.unwrap();
    assert_eq!(fresh, a.notices().await[..2]);
    assert_eq!(fresh[1].id, original[1].id);
    assert!(fresh[1].rev > original[1].rev);
}

/// A page of future notices can sit between visible entries. Scanning
/// must advance over those IDs without acknowledging them or a later edit.
#[tokio::test]
async fn marking_all_skips_whole_pages_of_unknown_notices() {
    let server = TestServer::new();
    let a = shelf("future-pages", new_library(&server).await.unwrap()).await;
    a.library.tell("shelf", "first", "visible").await.unwrap();
    let last = a.library.tell("shelf", "last", "visible").await.unwrap();
    let later = a.library.tell("shelf", "later", "visible").await.unwrap();
    a.exec("UPDATE fongo_app_notices SET id = -9223372036854775808 WHERE id = 1")
        .await;
    a.exec("UPDATE fongo_app_notices SET id = 9223372036854775807 WHERE id = 2")
        .await;
    a.exec(
        r#"WITH RECURSIVE rows(n) AS (SELECT 4 UNION ALL SELECT n+1 FROM rows WHERE n < 1537)
        INSERT INTO fongo_app_notices (id, kind, key, rev, at, data)
        SELECT n, 'future', n, 1, 0, '{"told":"future"}' FROM rows"#,
    )
    .await;
    let before = a.library.unseen().await.unwrap();
    assert_eq!(before.count, 3);
    let listing = a.notices().await;
    assert_eq!(a.library.notices_page(None, 3).await.unwrap(), listing);
    assert_eq!(
        a.library.unseen_notices_page(None, 3).await.unwrap(),
        listing
    );
    let mut position = None;
    for expected in &listing {
        let page = a.library.notices_page(position, 1).await.unwrap();
        assert_eq!(page.as_slice(), std::slice::from_ref(expected));
        position = Some(expected.shown());
    }
    assert!(
        a.library
            .notices_page(position, 1)
            .await
            .unwrap()
            .is_empty()
    );
    a.library.mark_all_seen(last.rev).await.unwrap();
    let after = a.library.unseen().await.unwrap();
    assert_eq!(
        after,
        Unseen {
            count: 1,
            version: before.version + 1
        }
    );
    let visible = a.notices().await;
    assert_eq!(
        a.library.unseen_notices_page(None, 3).await.unwrap(),
        visible[..1]
    );
    assert_eq!(visible[0].shown(), later);
    assert!(!visible[0].seen && visible[1].seen && visible[2].seen);
    a.library.mark_all_seen(last.rev).await.unwrap();
    assert_eq!(a.library.unseen().await.unwrap(), after);
    assert_eq!(
        a.count("SELECT count(*) FROM fongo_app_notices WHERE kind = 'future' AND seen < rev")
            .await,
        1534
    );
}

/// More unread conflicts can survive than fit in one acknowledgement
/// batch. A failure in a later batch must leave the earlier ones unread.
#[tokio::test]
async fn marking_many_conflicts_seen_commits_once() {
    let server = TestServer::new();
    let a = shelf("many-acknowledgements", new_library(&server).await.unwrap()).await;
    let first = a.library.tell("shelf", "first", "").await.unwrap();
    a.exec(
        "WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < 600)
            INSERT INTO fongo_app_notices (kind, key, rev, at, data)
            SELECT 'conflict', json_array('books', n, 'title'), 1, 0,
                   json_object('told', 'conflict', 'collection', 'books', 'key', printf('[%d]', n),
                               'field', 'title', 'remote_won', json('false')) FROM rows",
    )
    .await;
    let before = a.library.unseen().await.unwrap();
    assert_eq!(before.count, 601);
    let mut listing = a.notices().await;
    let first_page = a.library.notices_page(None, 300).await.unwrap();
    assert_eq!(first_page, listing[..300]);
    let second_page = a
        .library
        .notices_page(Some(first_page[299].shown()), 301)
        .await
        .unwrap();
    assert_eq!(second_page, listing[300..]);
    listing.sort_by_key(|n| n.id);
    let shown: Vec<_> = listing.iter().map(Notice::shown).collect();
    a.exec(
        "CREATE TRIGGER refuse_last BEFORE UPDATE OF seen ON fongo_app_notices
            WHEN (SELECT count(*) FROM fongo_app_notices WHERE seen >= rev) = 600
            BEGIN SELECT RAISE(ABORT, 'last'); END",
    )
    .await;
    // Fail on the last update regardless of the order each method visits the IDs.
    // Each method must undo the first batch when the second fails.
    let start = std::time::Instant::now();
    assert!(a.library.mark_seen_if_unchanged(&listing).await.is_err());
    eprintln!("601 guarded marks with rollback took {:?}", start.elapsed());
    assert_eq!(a.library.unseen().await.unwrap(), before);
    let start = std::time::Instant::now();
    assert!(a.library.mark_seen(&shown).await.is_err());
    eprintln!(
        "601 revision marks with rollback took {:?}",
        start.elapsed()
    );
    assert_eq!(a.library.unseen().await.unwrap(), before);
    assert!(a.library.mark_all_seen(first.rev).await.is_err());
    assert_eq!(a.library.unseen().await.unwrap(), before);
    a.exec("DROP TRIGGER refuse_last").await;
    a.library.mark_all_seen(first.rev).await.unwrap();
    assert_eq!(
        a.library.unseen().await.unwrap(),
        Unseen {
            count: 0,
            version: before.version + 1
        }
    );
}

/// Acknowledging two stale entries cannot join the ID of one with the
/// revision of the other. A matching duplicate can still be acknowledged.
#[tokio::test]
async fn a_batch_matches_ids_and_revisions_as_pairs() {
    let server = TestServer::new();
    let a = shelf("paired-marks", new_library(&server).await.unwrap()).await;
    let first = a.library.tell("shelf", "one", "a").await.unwrap();
    let second = a.library.tell("shelf", "two", "b").await.unwrap();
    let before = a.library.unseen().await.unwrap();
    let mut stale = [first, second];
    stale[0].rev = second.rev;
    stale[1].rev = first.rev;
    a.library.mark_seen(&stale).await.unwrap();
    assert_eq!(a.library.unseen().await.unwrap(), before);
    let mut listing = a.notices().await;
    listing.push(listing[0].clone());
    listing[0].at -= 1;
    listing[1].rev = second.rev;
    a.library.mark_seen_if_unchanged(&listing).await.unwrap();
    let current = a.notices().await;
    assert!(current[0].seen && !current[1].seen);
    a.library
        .mark_seen(&[stale[0], first, first])
        .await
        .unwrap();
    assert_eq!(a.unseen().await, 0);
}

#[tokio::test]
async fn marking_unchanged_notices_skips_mismatches_and_commits_once() {
    let server = TestServer::new();
    let a = shelf("mark-unchanged", new_library(&server).await.unwrap()).await;
    for key in ["first", "second", "third"] {
        a.library.tell("shelf", key, "pending").await.unwrap();
    }
    let mut listing = a.notices().await;
    listing[1].at -= 1;
    let before = a.library.unseen().await.unwrap();
    a.exec(
        "CREATE TRIGGER refuse_first BEFORE UPDATE OF seen ON fongo_app_notices
            WHEN NEW.id = 1 BEGIN SELECT RAISE(ABORT, 'first'); END",
    )
    .await;
    assert!(a.library.mark_seen_if_unchanged(&listing).await.is_err());
    assert_eq!(a.library.unseen().await.unwrap(), before);
    a.exec("DROP TRIGGER refuse_first").await;
    a.library.mark_seen_if_unchanged(&listing).await.unwrap();
    let after = *a.library.notices_changed().borrow();
    assert_eq!(
        after,
        Unseen {
            count: 1,
            version: before.version + 1
        }
    );
    let current = a.notices().await;
    assert!(current[0].seen && !current[1].seen && current[2].seen);
    a.library.mark_seen_if_unchanged(&listing).await.unwrap();
    assert_eq!(a.library.unseen().await.unwrap(), after);
}

/// A restored database can reuse both numbers of a notice on a different
/// book. Keep the original dialog open across two branches of the same file.
#[tokio::test]
async fn a_restored_database_cannot_acknowledge_a_different_conflict_from_a_stale_listing() {
    let (server, a, b) = two_shelves("restored-conflict", 2).await;
    b.exec("UPDATE books SET title = 'Remote'").await;
    b.sync(&server).await.unwrap();
    server.refuse_appends(Some(ErrorCode::Internal));
    let db = a.dir.join("library.db");
    let backup = a.dir.join("before-conflict.db");
    std::fs::copy(&db, &backup).unwrap();
    a.exec("UPDATE books SET title = 'Local' WHERE id = 1")
        .await;
    assert!(a.sync(&server).await.is_err());
    let shown = a.notices().await;
    assert_eq!(conflicts(&shown), 1);

    std::fs::copy(backup, db).unwrap();
    a.exec("UPDATE books SET title = 'Local' WHERE id = 2")
        .await;
    assert!(a.sync(&server).await.is_err());
    // Both dialogs can be shown within the same second.
    a.exec(&format!(
        "UPDATE fongo_app_notices SET at = {}",
        shown[0].at
    ))
    .await;
    let current = a.notices().await;
    assert_eq!(conflicts(&current), 1);
    assert_eq!(shown[0].shown(), current[0].shown());
    assert_ne!(shown[0].told, current[0].told);
    let mut db = a.conn().await;
    assert_eq!(shown[0].conflict_gid(&mut db).await.unwrap(), None);
    assert!(current[0].conflict_gid(&mut db).await.unwrap().is_some());
    let before = a.library.unseen().await.unwrap();
    a.library.mark_seen_if_unchanged(&shown).await.unwrap();
    assert_eq!(a.notices().await, current);
    assert_eq!(a.library.unseen().await.unwrap(), before);
    a.library.mark_seen_if_unchanged(&current).await.unwrap();
    assert_eq!(a.unseen().await, 0);
}

/// A background round must pick up another window's acknowledgement.
/// An explicit read also works if a restored database reused a revision.
#[tokio::test]
async fn an_idle_round_and_an_explicit_refresh_observe_other_writers() {
    let server = TestServer::new();
    let a = shelf("idle-notices", new_library(&server).await.unwrap()).await;
    a.sync(&server).await.unwrap();
    let other = open(a.dir.clone(), a.credentials.clone()).await;
    let badge = a.library.notices_changed();
    let first = a.library.tell("shelf", "first", "").await.unwrap();
    assert_eq!(badge.borrow().count, 1);
    let db = a.dir.join("library.db");
    let backup = a.dir.join("before-mark.db");
    std::fs::copy(&db, &backup).unwrap();
    other.library.mark_seen(&[first]).await.unwrap();
    a.sync(&server).await.unwrap();
    let seen = *badge.borrow();
    assert_eq!(seen.count, 0);
    assert_eq!(seen.version, first.rev + 1);

    // All connections are closed. Take the other branch from the same
    // backup, with a second telling in place of the acknowledgement.
    std::fs::copy(backup, db).unwrap();
    other.library.tell("shelf", "second", "").await.unwrap();
    let read = a.library.unseen().await.unwrap();
    assert_eq!(
        read,
        Unseen {
            version: seen.version,
            count: 2
        }
    );
    assert_eq!(*badge.borrow(), read);
}

async fn device_with_schema(
    name: &str,
    credentials: Credentials,
    schema: &str,
    registry: Registry,
) -> Shelf {
    let dir = scratch(name);
    let db = options(&dir.join("library.db"));
    let mut conn = db.connect().await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(schema))
        .execute(&mut conn)
        .await
        .unwrap();
    Replica::new(registry.clone())
        .install(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let mut config = Config::new(db, registry);
    config.state_dir = Some(dir.clone());
    let opened = Library::open(config, (), &()).await.unwrap();
    assert!(opened.problem.is_none());
    Shelf {
        dir,
        library: opened.library,
        credentials,
    }
}

#[tokio::test]
async fn a_required_identity_swap_reports_why_the_noticed_books_wait() {
    use fongo_sync_client::sqlite::HeldReason;

    async fn device(credentials: Credentials) -> Shelf {
        let registry = Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("isbn")
                .identity(&["isbn"]),
        ])
        .unwrap();
        device_with_schema(
            "required-swap",
            credentials,
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT NOT NULL UNIQUE)",
            registry,
        )
        .await
    }

    let server = TestServer::new();
    let a = device(new_library(&server).await.unwrap()).await;
    let b = device(join(&server, &a.credentials).await.unwrap()).await;
    a.exec("INSERT INTO books (title, isbn) VALUES ('one', 'x'), ('two', 'y')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();

    // The temporary value never reaches the receiver when all three edits are collected together.
    a.exec("UPDATE books SET isbn = 'z' WHERE title = 'one'")
        .await;
    a.exec("UPDATE books SET isbn = 'x' WHERE title = 'two'")
        .await;
    a.exec("UPDATE books SET isbn = 'y' WHERE title = 'one'")
        .await;
    a.sync(&server).await.unwrap();
    for _ in 0..2 {
        let synced = b.sync(&server).await.unwrap();
        let report = synced.last().unwrap();
        let held = &report.applied.held;
        assert_eq!(held.len(), 2);
        let notices = b.notices().await;
        for row in held {
            assert_eq!(row.reason, Some(HeldReason::ConstraintCycle));
            assert!(
                notices
                    .iter()
                    .any(|notice| notice.held_in(report) == Some(row))
            );
            assert!(
                notices
                    .iter()
                    .any(|n| matches!(&n.told, Told::Held { collection, gid, key }
                if collection == &row.collection && *gid == row.gid && key == &row.key))
            );
        }
        assert_eq!(
            b.count("SELECT count(*) FROM books WHERE (title, isbn) IN (('one','x'),('two','y'))")
                .await,
            2
        );
    }

    // Sync an intermediate value on its own before completing the swap.
    for isbn in ["z", "y"] {
        a.exec(&format!(
            "UPDATE books SET isbn = '{isbn}' WHERE title = 'one'"
        ))
        .await;
        a.sync(&server).await.unwrap();
        let synced = b.sync(&server).await.unwrap();
        assert!(synced.last().unwrap().applied.held.is_empty());
        assert_eq!(
            b.count(&format!(
                "SELECT count(*) FROM books WHERE (title, isbn) IN (('one','{isbn}'),('two','x'))"
            ))
            .await,
            2
        );
    }
}

async fn blocked_delete() -> (TestServer, Shelf, Shelf) {
    async fn device(credentials: Credentials) -> Shelf {
        let registry = Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            Collection::minted("books", "books", "id").reference("shelf", "shelves"),
        ])
        .unwrap();
        device_with_schema(
            "blocked-delete",
            credentials,
            "CREATE TABLE shelves(id INTEGER PRIMARY KEY, name TEXT);
             CREATE TABLE books(id INTEGER PRIMARY KEY, shelf INTEGER NOT NULL
                REFERENCES shelves(id) ON DELETE CASCADE);",
            registry,
        )
        .await
    }

    let server = TestServer::new();
    let a = device(new_library(&server).await.unwrap()).await;
    let b = device(join(&server, &a.credentials).await.unwrap()).await;
    a.exec("INSERT INTO shelves VALUES (1, 'old')").await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    a.exec("INSERT INTO books VALUES (1,1)").await;
    b.exec("DELETE FROM shelves").await;
    b.sync(&server).await.unwrap();
    (server, a, b)
}

#[tokio::test]
async fn held_notices_follow_the_entity_through_a_blocked_delete_and_recovery() {
    use fongo_sync_client::sqlite::HeldReason;

    let (server, a, b) = blocked_delete().await;
    let synced = a.sync(&server).await.unwrap();
    let report = synced.last().unwrap();
    let notices = a.notices().await;
    let find = |name: &str| {
        notices
            .iter()
            .find(|n| matches!(&n.told, Told::Held {collection, ..} if collection == name))
            .unwrap()
    };
    let shelf = find("shelves");
    let book = find("books");
    assert_eq!(
        shelf.held_in(report).unwrap().reason,
        Some(HeldReason::StillReferenced)
    );
    assert_eq!(
        book.held_in(report).unwrap().reason,
        Some(HeldReason::Sqlite {
            code: libsqlite3_sys::SQLITE_CONSTRAINT_NOTNULL
        })
    );
    let mut older = shelf.clone();
    let Told::Held { key, .. } = &mut older.told else {
        unreachable!()
    };
    *key = None;
    assert_eq!(older.held_in(report), shelf.held_in(report));
    let Told::Held { collection, .. } = &mut older.told else {
        unreachable!()
    };
    *collection = "books".into();
    assert!(older.held_in(report).is_none());

    a.exec("INSERT INTO shelves VALUES (2, 'new')").await;
    a.exec("UPDATE books SET shelf=2").await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let synced = a.sync(&server).await.unwrap();
    assert!(shelf.held_in(synced.last().unwrap()).is_none());
    assert!(book.held_in(synced.last().unwrap()).is_none());
    for peer in [&a, &b] {
        assert_eq!(peer.count("SELECT count(*) FROM shelves").await, 1);
        assert_eq!(
            peer.count(
                "SELECT count(*) FROM books JOIN shelves ON shelf=shelves.id WHERE name='new'"
            )
            .await,
            1
        );
    }
}

/// Both the original book and its repair reach the server, but the app
/// restarts before it learns either append succeeded.
#[tokio::test]
async fn a_blocked_delete_and_its_repair_survive_lost_replies_and_reopens() {
    use fongo_sync_client::sqlite::HeldReason;

    async fn lose_reply(server: &TestServer, a: &Shelf) -> usize {
        let before = server.log_len();
        server.reset_after(Endpoint::Append, 1);
        let failed = a.sync(server).await;
        assert!(
            matches!(
                failed,
                Err(SyncError::Client(fongo_sync_client::Error::Transport(_)))
            ),
            "{failed:?}"
        );
        let accepted = server.log_len();
        assert!(accepted > before);
        accepted
    }

    async fn reopen(a: Shelf) -> Shelf {
        let Shelf {
            dir,
            credentials,
            library,
        } = a;
        let mut config = Config::new(
            options(&dir.join("library.db")),
            library.replica().registry().clone(),
        );
        config.state_dir = Some(dir.clone());
        drop(library);
        let opened = Library::open(config, (), &()).await.unwrap();
        assert!(opened.problem.is_none());
        Shelf {
            dir,
            credentials,
            library: opened.library,
        }
    }

    let (server, a, b) = blocked_delete().await;
    let accepted = lose_reply(&server, &a).await;
    // The failed round saved its notices but did not replace the last successful report.
    assert_eq!(a.library.found().await.unwrap().unwrap().waiting, Some(0));
    let notices = a.notices().await;
    assert_eq!(notices.len(), 2, "{notices:?}");
    a.library.mark_seen_if_unchanged(&notices).await.unwrap();
    let seen = a.notices().await;
    assert!(seen.iter().all(|n| n.seen));

    let a = reopen(a).await;
    assert_eq!(a.notices().await, seen);
    let synced = a.sync(&server).await.unwrap();
    assert_eq!(server.log_len(), accepted);
    assert_eq!(a.notices().await, seen);
    let report = synced.last().unwrap();
    assert_eq!(report.applied.held.len(), 2);
    for notice in &seen {
        let row = notice.held_in(report).unwrap();
        let expected = match row.collection.as_str() {
            "shelves" => HeldReason::StillReferenced,
            "books" => HeldReason::Sqlite {
                code: libsqlite3_sys::SQLITE_CONSTRAINT_NOTNULL,
            },
            other => panic!("unexpected collection {other}"),
        };
        assert_eq!(row.reason, Some(expected));
    }
    assert_eq!(a.count("SELECT count(*) FROM books WHERE shelf=1").await, 1);
    let remote = b.sync(&server).await.unwrap();
    let remote_held = &remote.last().unwrap().applied.held;
    assert_eq!(remote_held.len(), 1);
    assert_eq!(remote_held[0].collection, "books");
    let book = remote_held[0].gid;
    assert!(remote_held[0].key.is_none());
    assert!(
        report
            .applied
            .held
            .iter()
            .any(|row| row.collection == "books" && row.gid == book && row.key.is_some())
    );

    a.exec("INSERT INTO shelves VALUES (2,'new')").await;
    a.exec("UPDATE books SET shelf=2").await;
    let repaired = lose_reply(&server, &a).await;
    let a = reopen(a).await;
    assert_eq!(a.library.found().await.unwrap().unwrap().waiting, Some(2));
    assert_eq!(b.library.found().await.unwrap().unwrap().waiting, Some(1));
    for peer in [&b, &a] {
        let synced = peer.sync(&server).await.unwrap();
        assert!(synced.last().unwrap().applied.held.is_empty());
        assert_eq!(
            peer.library.found().await.unwrap().unwrap().waiting,
            Some(0)
        );
        let mut conn = peer.conn().await;
        let key = peer
            .library
            .replica()
            .key_for_gid(&mut conn, "books", book)
            .await
            .unwrap();
        let keys: Vec<String> = sqlx::query_scalar("SELECT json_array(id) FROM books")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        assert_eq!(keys, [key.unwrap()]);
        conn.close().await.unwrap();
        assert_eq!(peer.count("SELECT count(*) FROM shelves").await, 1);
        assert_eq!(
            peer.count(
                "SELECT count(*) FROM books JOIN shelves ON shelf=shelves.id WHERE name='new'"
            )
            .await,
            1
        );
    }
    assert_eq!(server.log_len(), repaired);
    assert_eq!(a.notices().await, seen);
}

#[tokio::test]
async fn an_idle_scheduler_can_leave_entities_waiting_even_after_notices_are_read() {
    use fongo_sync_app::{IfDue, Scheduler, Status};

    let (server, a, _b) = blocked_delete().await;
    let scheduler = Scheduler::new(&a.dir, a.credentials.library_id(), "1");
    let mut conn = a.conn().await;
    let result = scheduler
        .sync_if_due(&mut conn, a.library.replica(), async |_| {
            a.sync(&server).await
        })
        .await
        .unwrap();
    assert!(matches!(result, IfDue::Ran(_)), "{result:?}");
    assert_eq!(scheduler.health().borrow().status, Status::Idle);
    let found = a.library.found().await.unwrap().unwrap();
    assert!(!found.blocked);
    assert_eq!(found.waiting, Some(2));
    a.library
        .mark_seen_if_unchanged(&a.notices().await)
        .await
        .unwrap();
    assert_eq!(a.unseen().await, 0);
    assert_eq!(a.library.found().await.unwrap(), Some(found));
}
