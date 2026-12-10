use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_testkit::schema::{LeftOut, left_out};
use sqlx::{Connection, SqliteConnection};

const SCHEMA: [&str; 4] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE loans (id INTEGER PRIMARY KEY, \
     book_id INTEGER REFERENCES books(id) ON DELETE CASCADE, \
     shelf_id INTEGER REFERENCES shelves(id), borrower TEXT)",
    "CREATE TABLE settings (key TEXT NOT NULL PRIMARY KEY, value TEXT)",
];

async fn schema() -> SqliteConnection {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    for statement in SCHEMA {
        sqlx::query(statement).execute(&mut conn).await.unwrap();
    }
    conn
}

fn books() -> Collection {
    Collection::minted("books", "books", "id").field("title")
}

fn shelves() -> Collection {
    Collection::minted("shelves", "shelves", "id").field("name")
}

fn loan(column: &str, collection: &str) -> LeftOut {
    LeftOut {
        table: "loans".into(),
        columns: vec![column.into()],
        collection: collection.into(),
    }
}

#[tokio::test]
async fn a_child_table_left_out_of_the_registry_is_reported_for_each_key() {
    let mut conn = schema().await;
    let registry = Registry::new(vec![books(), shelves()]).unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        [loan("book_id", "books"), loan("shelf_id", "shelves")]
    );

    let registry =
        Registry::new(vec![books().local_dependent("loans", "book_id"), shelves()]).unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        [loan("shelf_id", "shelves")],
        "only the key declared as a local dependent is left alone"
    );
}

#[tokio::test]
async fn a_child_table_declared_a_local_dependent_or_synced_is_not_reported() {
    let mut conn = schema().await;
    let declared = Registry::new(vec![
        books().local_dependent("loans", "book_id"),
        shelves().local_dependent("loans", "shelf_id"),
    ])
    .unwrap();
    assert_eq!(left_out(&mut conn, &declared).await.unwrap(), Vec::new());

    let synced = Registry::new(vec![
        books(),
        shelves(),
        Collection::minted("loans", "loans", "id")
            .owner("book_id", "books")
            .reference("shelf_id", "shelves")
            .field("borrower"),
    ])
    .unwrap();
    assert_eq!(left_out(&mut conn, &synced).await.unwrap(), Vec::new());
}

#[tokio::test]
async fn a_table_with_no_key_to_a_synced_table_is_not_reported() {
    let mut conn = schema().await;
    let registry = Registry::new(vec![
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
    ])
    .unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        Vec::new(),
        "loans names only tables that are not synced; books and shelves name nothing"
    );
}
