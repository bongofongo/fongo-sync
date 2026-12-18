//! A contact list: each person has separate entries (a phone number, an address), each its own
//! row keyed by a UUID the application mints, owned by the person. An entry's value and its
//! sharing tier are declared to change together, and the value reports conflicts.

#[allow(dead_code)]
mod common;

use common::*;
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_testkit::seeded::assert_settled;
use fongo_sync_testkit::{Device, TestServer};

const SCHEMA: [&str; 2] = [
    "CREATE TABLE people (id INTEGER PRIMARY KEY, uuid TEXT NOT NULL UNIQUE, name TEXT)",
    "CREATE TABLE entries (uuid TEXT NOT NULL PRIMARY KEY,
        person INTEGER NOT NULL REFERENCES people(id) ON DELETE CASCADE,
        kind TEXT NOT NULL, value TEXT, sharing TEXT)",
];

const PERSON: &str = "00000000-0000-4000-8000-0000000000c0";
const PHONE: &str = "00000000-0000-4000-8000-0000000000c1";
const EMAIL: &str = "00000000-0000-4000-8000-0000000000c2";
const ADDRESS: &str = "00000000-0000-4000-8000-0000000000c3";

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("people", "people", "id")
            .field("uuid")
            .field("name"),
        Collection::natural("entries", "entries", &["uuid"])
            .field("uuid")
            .owner("person", "people")
            .field("kind")
            .field_reporting_conflicts("value")
            .field("sharing")
            .together(&["value", "sharing"]),
    ])
    .unwrap()
}

/// Three devices that all hold the person with a phone number, an email address and an
/// address, each shared privately.
async fn contacts(server: &TestServer) -> Vec<Device> {
    let mut d = library_of(server, 3, &SCHEMA, &registry()).await;
    let person = format!("(SELECT id FROM people WHERE uuid = '{PERSON}')");
    run(
        &mut d[0],
        &[
            "BEGIN".to_owned(),
            format!("INSERT INTO people (uuid, name) VALUES ('{PERSON}', 'Dorothea')"),
            format!("INSERT INTO entries VALUES ('{PHONE}', {person}, 'phone', '111', 'private')"),
            format!(
                "INSERT INTO entries VALUES ('{EMAIL}', {person}, 'email', 'd@example.org', \
                 'private')"
            ),
            format!(
                "INSERT INTO entries VALUES ('{ADDRESS}', {person}, 'address', 'Lowick', \
                 'private')"
            ),
            "COMMIT".to_owned(),
        ],
    )
    .await;
    fongo_sync_testkit::settle(&mut d, server).await.unwrap();
    later().await;
    d
}

fn set(uuid: &str, assignments: &str) -> String {
    format!("UPDATE entries SET {assignments} WHERE uuid = '{uuid}'")
}

async fn entries(device: &mut Device) -> Vec<String> {
    strings(
        device,
        "SELECT e.kind || ' ' || COALESCE(e.value, '-') || ' ' || COALESCE(e.sharing, '-')
                || ' of ' || COALESCE(p.name, 'ORPHAN')
           FROM entries e LEFT JOIN people p ON p.id = e.person ORDER BY 1",
    )
    .await
}

/// Delivers in `order`, the first device's reply lost where `lossy`, then settles: what each
/// device was told.
async fn deliver(
    d: &mut [Device],
    server: &TestServer,
    [a, b, c]: [usize; 3],
    lossy: bool,
) -> Vec<Vec<String>> {
    let mut notes = vec![Vec::new(); d.len()];
    if lossy {
        lose_reply(&mut d[a], server).await;
    } else {
        sync_noting(&mut d[a], server, &mut notes[a]).await;
    }
    for i in [b, c, a] {
        sync_noting(&mut d[i], server, &mut notes[i]).await;
    }
    settle_noting(d, server, &mut notes).await;
    let keys = d[0].credentials.library().clone();
    assert_settled(d, server, &keys).await;
    notes
}

fn before(order: [usize; 3], x: usize, y: usize) -> bool {
    order.iter().position(|&i| i == x) < order.iter().position(|&i| i == y)
}

fn told_if(condition: bool, line: &str) -> Vec<String> {
    if condition {
        vec![line.to_owned()]
    } else {
        Vec::new()
    }
}

/// Device 0 changes the phone number and device 1 the email address, while device 2 removes
/// the email address, all apart; the removal is made before device 1's edit or after it.
/// Removal wins either way, and no report tells device 1 that its edit is gone.
#[tokio::test]
async fn edits_to_separate_entries_survive_and_a_removal_beats_an_edit_and_no_device_is_told() {
    for removed_first in [true, false] {
        for order in ORDERS {
            let at = format!("removed first {removed_first}, order {order:?}");
            let server = TestServer::new();
            server.page_batches(1);
            let mut d = contacts(&server).await;
            run(&mut d[0], &[set(PHONE, "value = '222'")]).await;
            later().await;
            if removed_first {
                run(
                    &mut d[2],
                    &[format!("DELETE FROM entries WHERE uuid = '{EMAIL}'")],
                )
                .await;
                later().await;
            }
            run(&mut d[1], &[set(EMAIL, "value = 'new@example.org'")]).await;
            if !removed_first {
                later().await;
                run(
                    &mut d[2],
                    &[format!("DELETE FROM entries WHERE uuid = '{EMAIL}'")],
                )
                .await;
            }

            let notes = deliver(&mut d, &server, order, true).await;
            for (i, device) in d.iter_mut().enumerate() {
                assert_eq!(
                    entries(device).await,
                    [
                        "address Lowick private of Dorothea",
                        "phone 222 private of Dorothea"
                    ],
                    "{at}, device {i}"
                );
            }
            assert_eq!(notes, vec![Vec::<String>::new(); 3], "{at}");
        }
    }
}

/// Device 1, apart, edits the phone number; then device 0 removes it and makes it again under
/// its UUID with a new value, syncing in between or not. Device 1 is told its edit lost only
/// where device 0's changes reached the server before its own: the report goes to whichever
/// device appends second.
#[tokio::test]
async fn an_entry_made_again_beats_a_stale_edit_whose_device_is_told_only_if_it_syncs_second() {
    for synced_between in [false, true] {
        for order in ORDERS {
            let at = format!("synced between {synced_between}, order {order:?}");
            let server = TestServer::new();
            server.page_batches(1);
            let mut d = contacts(&server).await;
            run(&mut d[1], &[set(PHONE, "value = 'stale'")]).await;
            run(&mut d[2], &[set(ADDRESS, "value = 'Tipton'")]).await;
            later().await;
            run(
                &mut d[0],
                &[format!("DELETE FROM entries WHERE uuid = '{PHONE}'")],
            )
            .await;
            if synced_between {
                d[0].sync(&server).await.unwrap();
            }
            later().await;
            let person = format!("(SELECT id FROM people WHERE uuid = '{PERSON}')");
            run(
                &mut d[0],
                &[format!(
                    "INSERT INTO entries VALUES ('{PHONE}', {person}, 'phone', 'restored', \
                     'family')"
                )],
            )
            .await;

            let notes = deliver(&mut d, &server, order, true).await;
            for (i, device) in d.iter_mut().enumerate() {
                assert_eq!(
                    entries(device).await,
                    [
                        "address Tipton private of Dorothea",
                        "email d@example.org private of Dorothea",
                        "phone restored family of Dorothea",
                    ],
                    "{at}, device {i}"
                );
            }
            let stale = told_if(
                before(order, 0, 1),
                "set conflict entries: value local stale remote restored; sharing local private \
                 remote family, remote won",
            );
            assert_eq!(notes, [vec![], stale, vec![]], "{at}");
        }
    }
}

/// Device 0 changes the phone number's value and sharing tier together; device 1, later and
/// apart, only its value. Device 2 edits the address. Device 1's set wins whole. Only the
/// device that appends second is told: device 0, whose set lost, only where device 1's changes
/// reached the server first; else device 1, whose set won.
#[tokio::test]
async fn a_value_and_its_sharing_tier_win_together_and_only_the_device_appending_second_is_told() {
    for lossy in [false, true] {
        for order in ORDERS {
            let at = format!("lost reply {lossy}, order {order:?}");
            let server = TestServer::new();
            server.page_batches(1);
            let mut d = contacts(&server).await;
            run(
                &mut d[0],
                &[set(PHONE, "value = '333', sharing = 'family'")],
            )
            .await;
            run(&mut d[2], &[set(ADDRESS, "value = 'Tipton'")]).await;
            later().await;
            run(&mut d[1], &[set(PHONE, "value = '444'")]).await;

            let notes = deliver(&mut d, &server, order, lossy).await;
            for (i, device) in d.iter_mut().enumerate() {
                assert_eq!(
                    entries(device).await,
                    [
                        "address Tipton private of Dorothea",
                        "email d@example.org private of Dorothea",
                        "phone 444 private of Dorothea",
                    ],
                    "{at}, device {i}"
                );
            }
            let lost = told_if(
                before(order, 1, 0),
                "set conflict entries: value local 333 remote 444; sharing local family remote \
                 private, remote won",
            );
            let won = told_if(
                before(order, 0, 1),
                "set conflict entries: value local 444 remote 333; sharing local private remote \
                 family, local won",
            );
            assert_eq!(notes, [lost, won, vec![]], "{at}");
        }
    }
}
