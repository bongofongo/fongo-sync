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
    LeftOut::Unsynced {
        table: "loans".into(),
        columns: vec![column.into()],
        collection: collection.into(),
    }
}

async fn run(conn: &mut SqliteConnection, statements: &[&str]) {
    for statement in statements {
        sqlx::query(statement).execute(&mut *conn).await.unwrap();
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
#[ignore = "reproduction: a pragma called by its bare name finds the temporary object, which is no function, and the check fails"]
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
