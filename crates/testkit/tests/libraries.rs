//! One person's items in two libraries, each with its own key, on the same server: moving an
//! item from one to the other, which the kernel knows nothing of, so the application copies it
//! into the target and deletes or marks it in the source. Device X holds both libraries, device
//! Y both, device Z only the source. Last, what a device holding only one library receives.

#[allow(dead_code)]
mod common;

use common::*;
use fongo_sync_client::protocol::LibraryKeys;
use fongo_sync_testkit::seeded::assert_settled;
use fongo_sync_testkit::{Device, TestServer, settle};
use sqlx::{AssertSqlSafe, query_as, query_scalar};

const U1: &str = "00000000-0000-4000-8000-0000000000b1";
const U2: &str = "00000000-0000-4000-8000-0000000000b2";
const U3: &str = "00000000-0000-4000-8000-0000000000b3";
const MEDIA: &str = "digest-3333";
const OTHER: &str = "digest-4444";

struct Home {
    server: TestServer,
    /// X, Y and Z in the source library.
    a: Vec<Device>,
    /// X and Y in the target library.
    b: Vec<Device>,
}

async fn home() -> Home {
    let server = TestServer::new();
    server.page_batches(1);
    let mut a = library(&server, 3).await;
    let b = library(&server, 2).await;
    import(
        &mut a[0],
        U1,
        MEDIA,
        &["kept"],
        &[("place", "north"), ("camera", "first")],
    )
    .await;
    run(
        &mut a[0],
        &[format!("UPDATE items SET rating = 3 WHERE uuid = '{U1}'")],
    )
    .await;
    settle(&mut a, &server).await.unwrap();
    later().await;
    Home { server, a, b }
}

fn text(value: Option<&str>) -> String {
    match value {
        Some(v) => format!("'{v}'"),
        None => "NULL".to_owned(),
    }
}

fn item(uuid: &str) -> String {
    format!("(SELECT item FROM aliases WHERE uuid = '{uuid}')")
}

/// Writes what `from` holds of the item known as `uuid` into `to`: the item itself where `to`
/// has none with its digest, else the fields that differ; tags and aliases it lacks; attributes
/// whose value differs.
async fn copy_item(from: &mut Device, to: &mut Device, uuid: &str) {
    let source = item(uuid);
    let (digest, title, rating): (String, Option<String>, Option<i64>) = query_as(AssertSqlSafe(
        format!("SELECT digest, title, rating FROM items WHERE id = {source}"),
    ))
    .fetch_one(&mut from.conn)
    .await
    .unwrap();
    let tags: Vec<String> = query_scalar(AssertSqlSafe(format!(
        "SELECT tag FROM item_tags WHERE item = {source}"
    )))
    .fetch_all(&mut from.conn)
    .await
    .unwrap();
    let attrs: Vec<(String, String)> = query_as(AssertSqlSafe(format!(
        "SELECT key, value FROM item_attrs WHERE item = {source}"
    )))
    .fetch_all(&mut from.conn)
    .await
    .unwrap();
    let names: Vec<String> = query_scalar(AssertSqlSafe(format!(
        "SELECT uuid FROM aliases WHERE item = {source}"
    )))
    .fetch_all(&mut from.conn)
    .await
    .unwrap();

    let target = format!("(SELECT id FROM items WHERE digest = '{digest}')");
    let rating = rating.map_or("NULL".to_owned(), |r| r.to_string());
    let title = text(title.as_deref());
    let mut statements = vec![
        "BEGIN".to_owned(),
        format!(
            "INSERT INTO items (uuid, digest, title, rating) VALUES ('{uuid}', '{digest}', \
             {title}, {rating}) ON CONFLICT DO UPDATE SET title = excluded.title, \
             rating = excluded.rating WHERE title IS NOT excluded.title \
             OR rating IS NOT excluded.rating"
        ),
    ];
    for name in names {
        statements.push(format!(
            "INSERT INTO aliases VALUES ('{name}', {target}) ON CONFLICT DO NOTHING"
        ));
    }
    for tag in tags {
        statements.push(format!(
            "INSERT INTO item_tags VALUES ({target}, '{tag}') ON CONFLICT DO NOTHING"
        ));
    }
    for (key, value) in attrs {
        statements.push(format!(
            "INSERT INTO item_attrs VALUES ({target}, '{key}', '{value}') \
             ON CONFLICT (item, key) DO UPDATE SET value = excluded.value \
             WHERE value IS NOT excluded.value"
        ));
    }
    statements.push("COMMIT".to_owned());
    run(to, &statements).await;
}

async fn journal(device: &mut Device) -> Vec<String> {
    query_scalar("SELECT uuid FROM moves ORDER BY uuid")
        .fetch_all(&mut device.conn)
        .await
        .unwrap()
}

/// The application's move, from its journal: copy into the target, and only once the target's
/// sync has returned, delete from the source together with the journal entry. Each step can be
/// repeated after a crash.
async fn complete_moves(a: &mut Device, b: &mut Device, server: &TestServer) {
    for uuid in journal(a).await {
        if holds(a, &uuid).await {
            copy_item(a, b, &uuid).await;
            b.sync(server).await.unwrap();
            run(
                a,
                &[
                    "BEGIN".to_owned(),
                    format!("DELETE FROM items WHERE id = {}", item(&uuid)),
                    format!("DELETE FROM moves WHERE uuid = '{uuid}'"),
                    "COMMIT".to_owned(),
                ],
            )
            .await;
        }
    }
    a.sync(server).await.unwrap();
}

/// What a device that syncs both libraries now finds: never neither.
async fn found_by_y(home: &mut Home) -> (bool, bool) {
    home.a[1].sync(&home.server).await.unwrap();
    home.b[1].sync(&home.server).await.unwrap();
    let in_a = holds(&mut home.a[1], U1).await;
    let in_b = holds(&mut home.b[1], U1).await;
    assert!(in_a || in_b, "the item is in neither library");
    (in_a, in_b)
}

async fn finish(home: &mut Home) {
    for devices in [&mut home.a, &mut home.b] {
        settle(devices, &home.server).await.unwrap();
        let keys = devices[0].credentials.library().clone();
        assert_settled(devices, &home.server, &keys).await;
    }
}

fn moved_item(title: &str, tags: &[&str], attrs: &[&str], rating: &str) -> Vec<String> {
    let mut expected = vec![
        format!("alias {U1} {MEDIA}"),
        format!("item {MEDIA} {U1} title={title} rating={rating} moved=-"),
    ];
    expected.extend(attrs.iter().map(|a| format!("attr {MEDIA} {a}")));
    expected.extend(tags.iter().map(|t| format!("tag {MEDIA} {t}")));
    expected.sort();
    expected
}

#[tokio::test]
async fn a_move_interrupted_at_any_step_finishes_once_and_is_never_in_neither_library() {
    for crash_after in 1..=5 {
        for lossy in [false, true] {
            let mut home = home().await;
            let at = format!("crash after step {crash_after}, lost replies {lossy}");
            for step in 1..=crash_after {
                let (a, b, server) = (&mut home.a[0], &mut home.b[0], &home.server);
                match step {
                    1 => run(a, &[format!("INSERT INTO moves VALUES ('{U1}', 'b')")]).await,
                    2 => copy_item(a, b, U1).await,
                    3 if lossy => lose_reply(b, server).await,
                    3 => {
                        b.sync(server).await.unwrap();
                    }
                    4 => {
                        run(
                            a,
                            &[
                                "BEGIN".to_owned(),
                                format!("DELETE FROM items WHERE id = {}", item(U1)),
                                format!("DELETE FROM moves WHERE uuid = '{U1}'"),
                                "COMMIT".to_owned(),
                            ],
                        )
                        .await
                    }
                    5 if lossy => lose_reply(a, server).await,
                    _ => {
                        a.sync(server).await.unwrap();
                    }
                }
                found_by_y(&mut home).await;
            }
            let (a, b) = (&mut home.a[0], &mut home.b[0]);
            complete_moves(a, b, &home.server).await;
            assert_eq!(found_by_y(&mut home).await, (false, true), "{at}");
            finish(&mut home).await;
            for (i, device) in home.a.iter_mut().enumerate() {
                assert_eq!(view(device).await, Vec::<String>::new(), "{at}, source {i}");
            }
            assert_eq!(journal(&mut home.a[0]).await, Vec::<String>::new(), "{at}");
            for (i, device) in home.b.iter_mut().enumerate() {
                assert_eq!(
                    view(device).await,
                    moved_item("-", &["kept"], &["camera=first", "place=north"], "3"),
                    "{at}, target {i}"
                );
            }
        }
    }
}

/// Y tags and retitles the item in the source while apart; X moves it, copying then deleting.
/// The deletion wins in the source, so Y's edit is in neither library, and nothing in Y's sync
/// report says so.
#[tokio::test]
async fn copied_then_deleted_an_edit_made_apart_in_the_source_reaches_neither_library() {
    let mut home = home().await;
    settle(&mut home.b, &home.server).await.unwrap();
    let source = item(U1);
    run(
        &mut home.a[1],
        &[
            format!("UPDATE items SET title = 'from y' WHERE id = {source}"),
            format!("INSERT INTO item_tags VALUES ({source}, 'late')"),
        ],
    )
    .await;
    later().await;
    let (a, b) = (&mut home.a[0], &mut home.b[0]);
    run(a, &[format!("INSERT INTO moves VALUES ('{U1}', 'b')")]).await;
    complete_moves(a, b, &home.server).await;

    let report = home.a[1].sync(&home.server).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:?}");
    assert!(report.applied.held.is_empty(), "{report:?}");
    finish(&mut home).await;
    for (i, device) in home.a.iter_mut().enumerate() {
        assert_eq!(view(device).await, Vec::<String>::new(), "source {i}");
    }
    for (i, device) in home.b.iter_mut().enumerate() {
        assert_eq!(
            view(device).await,
            moved_item("-", &["kept"], &["camera=first", "place=north"], "3"),
            "target {i}"
        );
    }
}

/// The move as a forwarding mark: X copies the item and marks it moved in the source, which
/// keeps the row; whichever device holds both libraries copies what a marked row holds into
/// the target after each sync of the source. Z, holding only the source, hides marked rows.
async fn forward(a: &mut Device, b: &mut Device, server: &TestServer) {
    a.sync(server).await.unwrap();
    let marked: Vec<String> = query_scalar(
        "SELECT a.uuid FROM aliases a JOIN items i ON i.id = a.item
          WHERE i.moved = 'b' AND a.uuid = i.uuid",
    )
    .fetch_all(&mut a.conn)
    .await
    .unwrap();
    for uuid in marked {
        copy_item(a, b, &uuid).await;
    }
    b.sync(server).await.unwrap();
}

#[tokio::test]
async fn moved_by_mark_edits_made_apart_in_the_source_reach_the_target() {
    let mut home = home().await;
    settle(&mut home.b, &home.server).await.unwrap();
    let source = item(U1);
    run(
        &mut home.a[1],
        &[
            format!("UPDATE items SET title = 'from y' WHERE id = {source}"),
            format!("INSERT INTO item_tags VALUES ({source}, 'late')"),
        ],
    )
    .await;
    run(
        &mut home.a[2],
        &[
            format!("INSERT INTO item_tags VALUES ({source}, 'from z')"),
            format!("INSERT INTO item_attrs VALUES ({source}, 'note', 'z')"),
        ],
    )
    .await;
    later().await;
    {
        let (a, b) = (&mut home.a[0], &mut home.b[0]);
        copy_item(a, b, U1).await;
        b.sync(&home.server).await.unwrap();
        run(
            a,
            &[format!(
                "UPDATE items SET moved = 'b' WHERE id = {}",
                item(U1)
            )],
        )
        .await;
        a.sync(&home.server).await.unwrap();
    }
    found_by_y(&mut home).await;

    for _ in 0..2 {
        for i in [1, 0] {
            let (a, b) = (&mut home.a[i], &mut home.b[i]);
            forward(a, b, &home.server).await;
        }
        home.a[2].sync(&home.server).await.unwrap();
    }
    finish(&mut home).await;
    for (i, device) in home.b.iter_mut().enumerate() {
        assert_eq!(
            view(device).await,
            moved_item(
                "from y",
                &["from z", "kept", "late"],
                &["camera=first", "note=z", "place=north"],
                "3"
            ),
            "target {i}"
        );
    }
    let shown: Vec<String> = query_scalar("SELECT uuid FROM items WHERE moved IS NULL")
        .fetch_all(&mut home.a[2].conn)
        .await
        .unwrap();
    assert_eq!(shown, Vec::<String>::new());
    assert_eq!(uuids(&mut home.a[2]).await, [U1]);
}

/// A household library and a private one: a device holding only the household's never
/// receives the private library's rows, and cannot open its envelopes with the household's
/// key. Inside one library every device receives every row: a row the application calls
/// private in the household library reaches Z too.
#[tokio::test]
async fn a_device_holding_only_the_household_library_receives_none_of_the_private_one() {
    let server = TestServer::new();
    let mut shared = library(&server, 2).await;
    let mut private = library(&server, 1).await;
    import(&mut shared[0], U1, MEDIA, &["household"], &[]).await;
    import(&mut shared[0], U3, "digest-5555", &["private"], &[]).await;
    import(&mut private[0], U2, OTHER, &["mine"], &[("note", "secret")]).await;
    private[0].sync(&server).await.unwrap();
    settle(&mut shared, &server).await.unwrap();

    assert_eq!(uuids(&mut shared[1]).await, [U1, U3]);
    assert!(!holds(&mut shared[1], U2).await);
    let household = shared[1].credentials.library().clone();
    let mine = private[0].credentials.library().clone();
    assert!(!server.log(mine.id).is_empty());
    assert!(!server.changes(&mine).is_empty());
    let forged = LibraryKeys::new(mine.id, *household.secret());
    assert!(server.changes(&forged).is_empty());
    let opened = format!("{:?}", server.changes(&household));
    assert!(opened.contains(U1) && !opened.contains(U2) && !opened.contains("secret"));
}
