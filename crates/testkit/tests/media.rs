//! Deduplicating media by content: devices apart each import a file as an item with a UUID of
//! its own, and the items whose digests match become one, declared as an identity on the digest.
//! Every UUID an item was imported under stays in `aliases`, as the identity keeps one of them
//! in the row.

#[allow(dead_code)]
mod common;

use common::*;
use fongo_sync_testkit::seeded::assert_settled;
use fongo_sync_testkit::{Device, TestServer, settle};

const U1: &str = "00000000-0000-4000-8000-0000000000a1";
const U2: &str = "00000000-0000-4000-8000-0000000000a2";
const U3: &str = "00000000-0000-4000-8000-0000000000a3";
const U4: &str = "00000000-0000-4000-8000-0000000000a4";
const SAME: &str = "digest-1111";
const OTHER: &str = "digest-2222";

async fn finish(devices: &mut [Device], server: &TestServer) {
    settle(devices, server).await.unwrap();
    let keys = devices[0].credentials.library().clone();
    assert_settled(devices, server, &keys).await;
}

#[tokio::test]
async fn two_imports_of_one_content_become_one_item_keeping_both_devices_choices() {
    for order @ [a, b, c] in ORDERS {
        let server = TestServer::new();
        server.page_batches(1);
        let mut d = library(&server, 3).await;
        import(
            &mut d[0],
            U1,
            SAME,
            &["beach", "holiday"],
            &[("camera", "first"), ("place", "north")],
        )
        .await;
        import(&mut d[2], U3, OTHER, &["work"], &[("camera", "third")]).await;
        later().await;
        import(
            &mut d[1],
            U2,
            SAME,
            &["beach", "family"],
            &[("lens", "wide"), ("place", "south")],
        )
        .await;
        later().await;
        run(
            &mut d[0],
            &[format!(
                "UPDATE items SET title = 'chosen on 0' WHERE uuid = '{U1}'"
            )],
        )
        .await;
        later().await;
        run(
            &mut d[1],
            &[format!("UPDATE items SET rating = 5 WHERE uuid = '{U2}'")],
        )
        .await;

        lose_reply(&mut d[a], &server).await;
        for i in [b, c, a] {
            d[i].sync(&server).await.unwrap();
        }
        finish(&mut d, &server).await;
        for (i, device) in d.iter_mut().enumerate() {
            assert_eq!(
                view(device).await,
                lines(&[
                    &format!("alias {U1} {SAME}"),
                    &format!("alias {U2} {SAME}"),
                    &format!("alias {U3} {OTHER}"),
                    &format!("attr {OTHER} camera=third"),
                    &format!("attr {SAME} camera=first"),
                    &format!("attr {SAME} lens=wide"),
                    &format!("attr {SAME} place=south"),
                    &format!("item {OTHER} {U3} title=- rating=- moved=-"),
                    &format!("item {SAME} {U2} title=chosen on 0 rating=5 moved=-"),
                    &format!("tag {OTHER} work"),
                    &format!("tag {SAME} beach"),
                    &format!("tag {SAME} family"),
                    &format!("tag {SAME} holiday"),
                ]),
                "order {order:?}, device {i}"
            );
        }
    }
}

#[tokio::test]
async fn an_edit_to_the_copy_whose_uuid_lost_arrives_late_and_lands_on_the_one_item() {
    let server = TestServer::new();
    let mut d = library(&server, 3).await;
    import(&mut d[0], U1, SAME, &["holiday"], &[]).await;
    d[0].sync(&server).await.unwrap();
    d[2].sync(&server).await.unwrap();
    later().await;
    import(&mut d[1], U2, SAME, &["family"], &[]).await;
    later().await;
    let item = of(U1);
    run(
        &mut d[2],
        &[
            format!("UPDATE items SET title = 'late' WHERE uuid = '{U1}'"),
            format!("INSERT INTO item_tags VALUES ({item}, 'late')"),
            format!("INSERT INTO item_attrs VALUES ({item}, 'note', 'late')"),
        ],
    )
    .await;

    settle(&mut d[..2], &server).await.unwrap();
    assert_eq!(uuids(&mut d[0]).await, [U2]);
    lose_reply(&mut d[2], &server).await;
    finish(&mut d, &server).await;
    for (i, device) in d.iter_mut().enumerate() {
        assert_eq!(
            view(device).await,
            lines(&[
                &format!("alias {U1} {SAME}"),
                &format!("alias {U2} {SAME}"),
                &format!("attr {SAME} note=late"),
                &format!("item {SAME} {U2} title=late rating=- moved=-"),
                &format!("tag {SAME} family"),
                &format!("tag {SAME} holiday"),
                &format!("tag {SAME} late"),
            ]),
            "device {i}"
        );
    }
}

#[tokio::test]
async fn deleting_ones_own_copy_before_meeting_the_other_leaves_the_others_import() {
    for order @ [a, b, c] in ORDERS {
        let server = TestServer::new();
        server.page_batches(1);
        let mut d = library(&server, 3).await;
        import(&mut d[0], U1, SAME, &["holiday"], &[("place", "north")]).await;
        d[0].sync(&server).await.unwrap();
        later().await;
        import(&mut d[1], U2, SAME, &["family"], &[("lens", "wide")]).await;
        later().await;
        run(
            &mut d[0],
            &[format!("DELETE FROM items WHERE uuid = '{U1}'")],
        )
        .await;
        import(&mut d[2], U3, OTHER, &[], &[]).await;

        lose_reply(&mut d[a], &server).await;
        for i in [b, c, a] {
            d[i].sync(&server).await.unwrap();
        }
        finish(&mut d, &server).await;
        for (i, device) in d.iter_mut().enumerate() {
            assert_eq!(
                view(device).await,
                lines(&[
                    &format!("alias {U2} {SAME}"),
                    &format!("alias {U3} {OTHER}"),
                    &format!("attr {SAME} lens=wide"),
                    &format!("item {OTHER} {U3} title=- rating=- moved=-"),
                    &format!("item {SAME} {U2} title=- rating=- moved=-"),
                    &format!("tag {SAME} family"),
                ]),
                "order {order:?}, device {i}"
            );
        }
    }
}

/// Two items made one, both devices having met both imports: one deletes the item while the
/// other, apart, tags and retitles it.
#[tokio::test]
async fn deleting_the_merged_item_wins_over_an_edit_made_apart() {
    for order @ [a, b, c] in ORDERS {
        let server = TestServer::new();
        server.page_batches(1);
        let mut d = library(&server, 3).await;
        import(&mut d[0], U1, SAME, &["holiday"], &[]).await;
        later().await;
        import(&mut d[1], U2, SAME, &["family"], &[]).await;
        settle(&mut d, &server).await.unwrap();
        later().await;
        run(
            &mut d[0],
            &[format!("DELETE FROM items WHERE digest = '{SAME}'")],
        )
        .await;
        let item = format!("(SELECT id FROM items WHERE digest = '{SAME}')");
        run(
            &mut d[1],
            &[
                format!("UPDATE items SET title = 'apart' WHERE digest = '{SAME}'"),
                format!("INSERT INTO item_tags VALUES ({item}, 'apart')"),
            ],
        )
        .await;
        import(&mut d[2], U3, OTHER, &[], &[]).await;

        lose_reply(&mut d[a], &server).await;
        for i in [b, c, a] {
            d[i].sync(&server).await.unwrap();
        }
        finish(&mut d, &server).await;
        for (i, device) in d.iter_mut().enumerate() {
            assert_eq!(
                view(device).await,
                lines(&[
                    &format!("alias {U3} {OTHER}"),
                    &format!("item {OTHER} {U3} title=- rating=- moved=-"),
                ]),
                "order {order:?}, device {i}"
            );
            assert_eq!(held(device).await, Vec::<String>::new(), "device {i}");
        }
    }
}

#[tokio::test]
async fn the_same_content_imported_again_after_its_deletion_is_a_new_item() {
    let server = TestServer::new();
    let mut d = library(&server, 3).await;
    import(&mut d[0], U1, SAME, &["holiday"], &[("place", "north")]).await;
    later().await;
    import(&mut d[1], U2, SAME, &["family"], &[]).await;
    settle(&mut d, &server).await.unwrap();
    run(
        &mut d[2],
        &[format!(
            "UPDATE items SET rating = 4 WHERE digest = '{SAME}'"
        )],
    )
    .await;
    settle(&mut d, &server).await.unwrap();
    run(
        &mut d[0],
        &[format!("DELETE FROM items WHERE digest = '{SAME}'")],
    )
    .await;
    settle(&mut d, &server).await.unwrap();
    later().await;
    import(&mut d[1], U4, SAME, &["again"], &[]).await;
    finish(&mut d, &server).await;
    for (i, device) in d.iter_mut().enumerate() {
        assert_eq!(
            view(device).await,
            lines(&[
                &format!("alias {U4} {SAME}"),
                &format!("item {SAME} {U4} title=- rating=- moved=-"),
                &format!("tag {SAME} again"),
            ]),
            "device {i}"
        );
    }
}
