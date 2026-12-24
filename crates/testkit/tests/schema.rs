use fongo_sync_client::sqlite::core::Value;
use fongo_sync_client::sqlite::{Collection, LocalDefault, Registry, Replica};
use fongo_sync_testkit::schema::{LeftOut, left_out};
use fongo_sync_testkit::{Device, TestServer, join, new_library, settle};
use sqlx::{AssertSqlSafe, Connection, SqliteConnection};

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
    LeftOut::Unsynced {
        table: "loans".into(),
        columns: vec![column.into()],
        collection: collection.into(),
    }
}

fn undeclared(column: &str, collection: &str) -> LeftOut {
    LeftOut::Undeclared {
        table: "loans".into(),
        columns: vec![column.into()],
        collection: collection.into(),
    }
}

async fn run(conn: &mut SqliteConnection, statements: &[&str]) {
    for statement in statements {
        sqlx::query(AssertSqlSafe(*statement))
            .execute(&mut *conn)
            .await
            .unwrap();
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

/// The usual rebuild of a table renames it away, and SQLite rewrites every key naming it to name
/// the old one, which is then dropped.
#[tokio::test]
async fn a_key_left_naming_a_table_that_is_gone_is_reported() {
    let mut conn = schema().await;
    run(
        &mut conn,
        &[
            "ALTER TABLE books RENAME TO books_old",
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, subtitle TEXT)",
            "INSERT INTO books (id, title) SELECT id, title FROM books_old",
            "DROP TABLE books_old",
        ],
    )
    .await;
    let registry = Registry::new(vec![books(), shelves()]).unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        [
            LeftOut::Unsynced {
                table: "loans".into(),
                columns: vec!["shelf_id".into()],
                collection: "shelves".into(),
            },
            LeftOut::Dangling {
                table: "loans".into(),
                columns: vec!["book_id".into()],
                names: "books_old".into(),
            },
        ]
    );
}

#[tokio::test]
async fn a_table_the_registry_names_that_is_not_there_or_is_hidden_is_reported() {
    let mut conn = schema().await;
    run(
        &mut conn,
        &[
            "CREATE TEMP TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
            "CREATE TEMP TABLE loans (id INTEGER PRIMARY KEY)",
            "CREATE TEMP VIEW shelves AS SELECT 1 AS id, 'kept' AS name",
        ],
    )
    .await;
    let registry = Registry::new(vec![
        books().local_dependent("lendings", "book_id"),
        shelves(),
    ])
    .unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        [
            loan("book_id", "books"),
            loan("shelf_id", "shelves"),
            LeftOut::Missing {
                table: "lendings".into()
            },
            LeftOut::Shadowed {
                table: "books".into()
            },
            LeftOut::Shadowed {
                table: "shelves".into()
            },
        ],
        "the temporary loans hides nothing the registry names, nor the keys of the main one"
    );
}

/// A key of several columns is declared by the column that holds the collection's key.
#[tokio::test]
async fn a_key_of_several_columns_is_declared_by_its_column_holding_the_key() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    run(
        &mut conn,
        &[
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, UNIQUE (id, title))",
            "CREATE TABLE loans (id INTEGER PRIMARY KEY, book INTEGER, title TEXT, \
             FOREIGN KEY (book, title) REFERENCES books (id, title))",
        ],
    )
    .await;
    let both = LeftOut::Unsynced {
        table: "loans".into(),
        columns: vec!["book".into(), "title".into()],
        collection: "books".into(),
    };
    let registry = Registry::new(vec![books()]).unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        std::slice::from_ref(&both)
    );
    let registry = Registry::new(vec![books().local_dependent("loans", "book")]).unwrap();
    assert_eq!(left_out(&mut conn, &registry).await.unwrap(), []);
    let registry = Registry::new(vec![books().local_dependent("loans", "title")]).unwrap();
    assert_eq!(left_out(&mut conn, &registry).await.unwrap(), [both]);
}

/// A key of several columns naming no parent columns names the parent's primary key, column by
/// column: it is declared by the column at the place of the collection's key.
#[tokio::test]
async fn a_key_naming_no_parent_columns_is_declared_by_the_column_at_the_keys_place() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    run(
        &mut conn,
        &[
            "CREATE TABLE books (id INTEGER NOT NULL, title TEXT NOT NULL, \
             PRIMARY KEY (title, id))",
            "CREATE TABLE loans (id INTEGER PRIMARY KEY, book_title TEXT, book INTEGER, \
             FOREIGN KEY (book_title, book) REFERENCES books)",
        ],
    )
    .await;
    let registry = Registry::new(vec![books().local_dependent("loans", "book")]).unwrap();
    assert_eq!(left_out(&mut conn, &registry).await.unwrap(), []);
    let registry = Registry::new(vec![books().local_dependent("loans", "book_title")]).unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        [LeftOut::Unsynced {
            table: "loans".into(),
            columns: vec!["book_title".into(), "book".into()],
            collection: "books".into(),
        }]
    );
}

/// Temporary objects named as the pragmas the check reads change nothing it reports.
#[tokio::test]
async fn temporary_objects_named_as_sqlite_s_pragmas_change_nothing_reported() {
    let registry = Registry::new(vec![books(), shelves()]).unwrap();
    for name in ["pragma_foreign_key_list", "pragma_table_info"] {
        for kind in ["VIEW", "TABLE"] {
            let mut conn = schema().await;
            let made = match kind {
                "VIEW" => format!("CREATE TEMP VIEW {name} AS SELECT 'x' AS name"),
                _ => format!("CREATE TEMP TABLE {name} (name TEXT)"),
            };
            run(&mut conn, &[&made]).await;
            assert_eq!(
                left_out(&mut conn, &registry).await.unwrap(),
                [loan("book_id", "books"), loan("shelf_id", "shelves")],
                "{kind} {name}"
            );
        }
    }
}

/// A plain field carries a local id as the device that wrote it numbers its rows: the loan of one
/// book arrives as the loan of another.
#[tokio::test]
async fn a_local_id_synced_as_a_plain_field_names_another_row_elsewhere_and_is_reported() {
    let registry = Registry::new(vec![
        books(),
        shelves(),
        Collection::minted("loans", "loans", "id")
            .field("book_id")
            .reference("shelf_id", "shelves")
            .field("borrower"),
    ])
    .unwrap();
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let second = join(&server, &first).await.unwrap();
    let mut devices = Vec::new();
    for credentials in [first, second] {
        let replica = Replica::new(registry.clone());
        let device = Device::in_memory(&SCHEMA, replica, credentials).await;
        devices.push(device.unwrap());
    }
    for (device, write) in [
        (0, "INSERT INTO books (id, title) VALUES (1, 'Middlemarch')"),
        (0, "INSERT INTO loans (book_id, borrower) VALUES (1, 'Ann')"),
        (1, "INSERT INTO books (id, title) VALUES (1, 'Emma')"),
    ] {
        devices[device].execute(write).await.unwrap();
    }
    settle(&mut devices, &server).await.unwrap();
    let mut lent = Vec::new();
    for device in &mut devices {
        let title: String =
            sqlx::query_scalar("SELECT title FROM books JOIN loans ON loans.book_id = books.id")
                .fetch_one(&mut device.conn)
                .await
                .unwrap();
        lent.push(title);
    }
    assert_eq!(lent, ["Middlemarch", "Emma"]);

    assert_eq!(
        left_out(&mut devices[0].conn, &registry).await.unwrap(),
        [undeclared("book_id", "books")],
        "the key declared as a reference is left alone"
    );
}

#[tokio::test]
async fn a_key_between_synced_tables_is_reported_unless_its_column_is_declared_local() {
    let mut conn = schema().await;
    let loans = || Collection::minted("loans", "loans", "id").field("borrower");
    let registry = Registry::new(vec![books(), shelves(), loans()]).unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        [
            undeclared("book_id", "books"),
            undeclared("shelf_id", "shelves")
        ]
    );
    let registry = Registry::new(vec![
        books().local_dependent("loans", "book_id"),
        shelves(),
        loans().local_default("shelf_id", LocalDefault::Value(Value::Null)),
    ])
    .unwrap();
    assert_eq!(left_out(&mut conn, &registry).await.unwrap(), []);
    // Declaring a column a local dependent does not keep a field from being sent.
    let registry = Registry::new(vec![
        books().local_dependent("loans", "book_id"),
        shelves().local_dependent("loans", "shelf_id"),
        loans().field("book_id"),
    ])
    .unwrap();
    assert_eq!(
        left_out(&mut conn, &registry).await.unwrap(),
        [undeclared("book_id", "books")]
    );
}

/// The key of a row synced by its fields is the same everywhere, and so is a column that is not
/// the local id: a plain field carries either.
#[tokio::test]
async fn a_key_naming_no_local_id_is_not_reported_between_synced_tables() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    run(
        &mut conn,
        &[
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT UNIQUE)",
            "CREATE TABLE tags (name TEXT NOT NULL PRIMARY KEY)",
            "CREATE TABLE loans (id INTEGER PRIMARY KEY, isbn TEXT REFERENCES books(isbn), \
             tag TEXT REFERENCES tags)",
        ],
    )
    .await;
    let registry = Registry::new(vec![
        books().field("isbn"),
        Collection::natural("tags", "tags", &["name"]).field("name"),
        Collection::minted("loans", "loans", "id")
            .field("isbn")
            .field("tag"),
    ])
    .unwrap();
    assert_eq!(left_out(&mut conn, &registry).await.unwrap(), []);
}
