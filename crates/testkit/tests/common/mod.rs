//! Helpers for the scenario tests. First a media catalogue: items named by a UUID the
//! application mints and by the digest of their content, with tags, attributes and every UUID an
//! item has been known by; after it, what the other scenarios share.

use std::time::Duration;

use fongo_sync_client::sqlite::core::Value;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{Credentials, SyncReport};
use fongo_sync_testkit::{Device, Endpoint, TestServer, join, new_library};
use sqlx::{AssertSqlSafe, query_scalar};

pub const SCHEMA: [&str; 5] = [
    "CREATE TABLE items (id INTEGER PRIMARY KEY, uuid TEXT NOT NULL UNIQUE,
        digest TEXT NOT NULL UNIQUE, title TEXT, rating INTEGER, moved TEXT)",
    "CREATE TABLE item_tags (item INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE,
        tag TEXT NOT NULL, PRIMARY KEY (item, tag))",
    "CREATE TABLE item_attrs (item INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE,
        key TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (item, key))",
    "CREATE TABLE aliases (uuid TEXT NOT NULL PRIMARY KEY,
        item INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE)",
    "CREATE TABLE moves (uuid TEXT NOT NULL PRIMARY KEY, target TEXT NOT NULL)",
];

pub const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

pub fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("items", "items", "id")
            .field("uuid")
            .field("digest")
            .field("title")
            .field("rating")
            .field("moved")
            .identity(&["digest"]),
        Collection::natural("item_tags", "item_tags", &["item", "tag"])
            .owner("item", "items")
            .field("tag"),
        Collection::natural("item_attrs", "item_attrs", &["item", "key"])
            .owner("item", "items")
            .field("key")
            .field("value"),
        Collection::natural("aliases", "aliases", &["uuid"])
            .field("uuid")
            .owner("item", "items"),
    ])
    .unwrap()
}

pub async fn device(credentials: Credentials) -> Device {
    Device::in_memory(&SCHEMA, Replica::new(registry()), credentials)
        .await
        .unwrap()
}

pub async fn library(server: &TestServer, n: usize) -> Vec<Device> {
    let first = new_library(server).await.unwrap();
    let mut devices = vec![device(first.clone()).await];
    for _ in 1..n {
        devices.push(device(join(server, &first).await.unwrap()).await);
    }
    devices
}

pub async fn later() {
    tokio::time::sleep(Duration::from_millis(3)).await;
}

pub async fn run(device: &mut Device, statements: &[String]) {
    for statement in statements {
        device.execute(statement).await.unwrap();
    }
}

pub fn of(uuid: &str) -> String {
    format!("(SELECT id FROM items WHERE uuid = '{uuid}')")
}

pub async fn import(
    device: &mut Device,
    uuid: &str,
    digest: &str,
    tags: &[&str],
    attrs: &[(&str, &str)],
) {
    let item = of(uuid);
    let mut statements = vec![
        "BEGIN".to_owned(),
        format!("INSERT INTO items (uuid, digest) VALUES ('{uuid}', '{digest}')"),
        format!("INSERT INTO aliases VALUES ('{uuid}', {item})"),
    ];
    for tag in tags {
        statements.push(format!("INSERT INTO item_tags VALUES ({item}, '{tag}')"));
    }
    for (key, value) in attrs {
        statements.push(format!(
            "INSERT INTO item_attrs VALUES ({item}, '{key}', '{value}')"
        ));
    }
    statements.push("COMMIT".to_owned());
    run(device, &statements).await;
}

/// What the application shows, by digest; children start the join so an orphan shows.
pub async fn view(device: &mut Device) -> Vec<String> {
    query_scalar(
        "SELECT 'item ' || digest || ' ' || uuid || ' title=' || COALESCE(title, '-')
                || ' rating=' || COALESCE(rating, '-') || ' moved=' || COALESCE(moved, '-')
           FROM items
         UNION ALL SELECT 'tag ' || COALESCE(i.digest, 'ORPHAN') || ' ' || t.tag
           FROM item_tags t LEFT JOIN items i ON i.id = t.item
         UNION ALL SELECT 'attr ' || COALESCE(i.digest, 'ORPHAN') || ' ' || a.key || '=' || a.value
           FROM item_attrs a LEFT JOIN items i ON i.id = a.item
         UNION ALL SELECT 'alias ' || a.uuid || ' ' || COALESCE(i.digest, 'ORPHAN')
           FROM aliases a LEFT JOIN items i ON i.id = a.item
         ORDER BY 1",
    )
    .fetch_all(&mut device.conn)
    .await
    .unwrap()
}

pub async fn uuids(device: &mut Device) -> Vec<String> {
    query_scalar("SELECT uuid FROM items ORDER BY uuid")
        .fetch_all(&mut device.conn)
        .await
        .unwrap()
}

pub async fn holds(device: &mut Device, uuid: &str) -> bool {
    let n: i64 = query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM aliases WHERE uuid = '{uuid}'"
    )))
    .fetch_one(&mut device.conn)
    .await
    .unwrap();
    n > 0
}

pub async fn held(device: &mut Device) -> Vec<String> {
    let inspection = device.replica.inspect(&mut device.conn).await.unwrap();
    inspection
        .held
        .iter()
        .map(|(collection, gid)| format!("{collection} {gid:?}"))
        .collect()
}

/// The server carries out an append and the reply is lost; the device later sends it again
/// and the server stores the envelope twice.
pub async fn lose_reply(device: &mut Device, server: &TestServer) {
    let before = server.log_len();
    server.reset_after(Endpoint::Append, 1);
    assert!(device.sync(server).await.is_err());
    assert_eq!(server.log_len(), before + 1);
    server.behave();
    server.repeat_last(1);
}

pub fn lines(expected: &[&str]) -> Vec<String> {
    let mut lines: Vec<String> = expected.iter().map(|s| (*s).to_owned()).collect();
    lines.sort();
    lines
}

/// One device of another application's schema and registry.
pub async fn device_of(schema: &[&str], registry: &Registry, credentials: Credentials) -> Device {
    Device::in_memory(schema, Replica::new(registry.clone()), credentials)
        .await
        .unwrap()
}

pub async fn library_of(
    server: &TestServer,
    n: usize,
    schema: &[&str],
    registry: &Registry,
) -> Vec<Device> {
    let first = new_library(server).await.unwrap();
    let mut devices = vec![device_of(schema, registry, first.clone()).await];
    for _ in 1..n {
        let credentials = join(server, &first).await.unwrap();
        devices.push(device_of(schema, registry, credentials).await);
    }
    devices
}

pub fn value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_owned(),
        Value::Int(i) => i.to_string(),
        Value::Real(r) => r.to_string(),
        Value::Text(t) => t.clone(),
        Value::Blob(b) => format!("{b:?}"),
        Value::Ref(g) => g.to_hex(),
    }
}

/// What a sync report tells the application of its own edits that met others: one line per
/// conflict and per set conflict, naming who won.
pub fn told(report: &SyncReport) -> Vec<String> {
    let winner = |remote_won: bool| {
        if remote_won {
            "remote won"
        } else {
            "local won"
        }
    };
    let mut lines = Vec::new();
    for c in &report.applied.conflicts {
        lines.push(format!(
            "conflict {} {}: local {} remote {}, {}",
            c.collection,
            c.field,
            value(&c.local),
            value(&c.remote),
            winner(c.remote_won)
        ));
    }
    for s in &report.applied.set_conflicts {
        let fields: Vec<String> = s
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{} local {} remote {}",
                    f.field,
                    value(&f.local),
                    value(&f.remote)
                )
            })
            .collect();
        lines.push(format!(
            "set conflict {}: {}, {}",
            s.collection,
            fields.join("; "),
            winner(s.remote_won)
        ));
    }
    lines
}

/// One sync whose report's conflicts are noted; a failed sync is noted as such.
pub async fn sync_noting(device: &mut Device, server: &TestServer, notes: &mut Vec<String>) {
    match device.sync(server).await {
        Ok(report) => notes.extend(told(&report)),
        Err(error) => notes.push(format!("failed: {error}")),
    }
}

/// [`settle`](fongo_sync_testkit::settle), noting what each device's reports tell it.
pub async fn settle_noting(devices: &mut [Device], server: &TestServer, notes: &mut [Vec<String>]) {
    for _ in 0..16 {
        let mut moved = false;
        for (device, notes) in devices.iter_mut().zip(notes.iter_mut()) {
            let report = device.sync(server).await.unwrap();
            notes.extend(told(&report));
            moved |= report.sent > 0 || report.received > 0;
        }
        if !moved {
            return;
        }
    }
    panic!("the devices were still sending after sixteen rounds");
}

pub async fn strings(device: &mut Device, query: &str) -> Vec<String> {
    query_scalar(AssertSqlSafe(query.to_owned()))
        .fetch_all(&mut device.conn)
        .await
        .unwrap()
}
