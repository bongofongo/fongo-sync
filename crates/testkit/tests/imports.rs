//! A book list filled by importing records from an outside catalogue. A book is named by a UUID
//! the application mints, and by two identifiers the source may or may not know: an ISBN and a
//! second catalogue's id, each declared an identity on its own. Every identifier a device
//! imported is kept in `book_ids`. `src_title` and `src_year` hold what the source last said.
//! `settings` is the device's own and outside the registry.

#[allow(dead_code)]
mod common;

use common::*;
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_testkit::seeded::assert_settled;
use fongo_sync_testkit::{Device, TestServer, settle};
use sqlx::{AssertSqlSafe, query_as};

const SCHEMA: [&str; 3] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, uuid TEXT NOT NULL UNIQUE,
        isbn TEXT UNIQUE, catalogue TEXT UNIQUE, title TEXT, year INTEGER,
        src_title TEXT, src_year INTEGER)",
    "CREATE TABLE book_ids (book INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        scheme TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (book, scheme, value))",
    "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
];

const U: [&str; 3] = [
    "00000000-0000-4000-8000-0000000000d0",
    "00000000-0000-4000-8000-0000000000d1",
    "00000000-0000-4000-8000-0000000000d2",
];
const OTHER: &str = "00000000-0000-4000-8000-0000000000d9";
const THIRD: &str = "00000000-0000-4000-8000-0000000000d8";
const ISBN: &str = "9780141439549";
const CATALOGUE: &str = "OL-1234";

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("uuid")
            .field("isbn")
            .field("catalogue")
            .field("title")
            .field("year")
            .field("src_title")
            .field("src_year")
            .identity(&["isbn"])
            .identity(&["catalogue"]),
        Collection::natural("book_ids", "book_ids", &["book", "scheme", "value"])
            .owner("book", "books")
            .field("scheme")
            .field("value"),
    ])
    .unwrap()
}

fn text(value: Option<&str>) -> String {
    value.map_or("NULL".to_owned(), |v| format!("'{v}'"))
}

/// Imports a book the source knows by `isbn`, `catalogue` or both.
async fn import(
    device: &mut Device,
    uuid: &str,
    isbn: Option<&str>,
    catalogue: Option<&str>,
    title: &str,
) {
    let book = format!("(SELECT id FROM books WHERE uuid = '{uuid}')");
    let mut statements = vec![
        "BEGIN".to_owned(),
        format!(
            "INSERT INTO books (uuid, isbn, catalogue, title, src_title) VALUES ('{uuid}', {}, \
             {}, '{title}', '{title}')",
            text(isbn),
            text(catalogue)
        ),
    ];
    for (scheme, id) in [("isbn", isbn), ("catalogue", catalogue)] {
        if let Some(id) = id {
            statements.push(format!(
                "INSERT INTO book_ids VALUES ({book}, '{scheme}', '{id}')"
            ));
        }
    }
    statements.push("COMMIT".to_owned());
    run(device, &statements).await;
}

async fn books(device: &mut Device) -> Vec<String> {
    strings(
        device,
        "SELECT COALESCE(isbn, '-') || ' ' || COALESCE(catalogue, '-') || ' ' || title
                || ' ' || COALESCE(year, '-')
           FROM books ORDER BY 1",
    )
    .await
}

async fn finish(d: &mut [Device], server: &TestServer) {
    settle(d, server).await.unwrap();
    let keys = d[0].credentials.library().clone();
    assert_settled(d, server, &keys).await;
}

/// Device 0's source knows the ISBN only, device 1's both identifiers, device 2's the
/// catalogue id only. The three import apart, in the order `written`, and deliver in `order`;
/// where `lossy`, the first device's reply is lost and its envelope stored twice; where `paged`,
/// the server hands out one batch per page.
async fn three_imports(
    written: [usize; 3],
    order: [usize; 3],
    lossy: bool,
    paged: bool,
) -> Vec<Device> {
    let server = TestServer::new();
    if paged {
        server.page_batches(1);
    }
    let mut d = library_of(&server, 3, &SCHEMA, &registry()).await;
    for i in written {
        let (isbn, catalogue) = match i {
            0 => (Some(ISBN), None),
            1 => (Some(ISBN), Some(CATALOGUE)),
            _ => (None, Some(CATALOGUE)),
        };
        import(&mut d[i], U[i], isbn, catalogue, "Middlemarch").await;
        later().await;
    }
    let [a, b, c] = order;
    if lossy {
        lose_reply(&mut d[a], &server).await;
    } else {
        d[a].sync(&server).await.unwrap();
    }
    for i in [b, c, a] {
        d[i].sync(&server).await.unwrap();
    }
    finish(&mut d, &server).await;
    d
}

#[tokio::test]
async fn overlapping_identifiers_end_as_one_book_in_every_write_and_delivery_order() {
    for lossy in [false, true] {
        for paged in [false, true] {
            for written in ORDERS {
                for order in ORDERS {
                    let at = format!(
                        "lost reply {lossy}, paged {paged}, written {written:?}, delivered {order:?}"
                    );
                    let mut d = three_imports(written, order, lossy, paged).await;
                    for (i, device) in d.iter_mut().enumerate() {
                        assert_eq!(
                            books(device).await,
                            [format!("{ISBN} {CATALOGUE} Middlemarch -")],
                            "{at}, device {i}"
                        );
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Reimport {
    /// Writes every field the source has into the row.
    Whole,
    /// Writes a field only where the source's value differs from what it said last time, which
    /// the row keeps beside the user's value.
    WhereTheSourceMoved,
}

async fn reimport(device: &mut Device, how: Reimport) {
    let row = format!("isbn = '{ISBN}'");
    let statements = match how {
        Reimport::Whole => vec![format!(
            "UPDATE books SET title = 'Middlemarch', year = 1871, src_title = 'Middlemarch',
                src_year = 1871 WHERE {row}"
        )],
        Reimport::WhereTheSourceMoved => vec![
            "BEGIN".to_owned(),
            format!(
                "UPDATE books SET title = 'Middlemarch', src_title = 'Middlemarch'
                  WHERE {row} AND src_title IS NOT 'Middlemarch'"
            ),
            format!(
                "UPDATE books SET year = 1871, src_year = 1871
                  WHERE {row} AND src_year IS NOT 1871"
            ),
            "COMMIT".to_owned(),
        ],
    };
    run(device, &statements).await;
}

/// Device 0 imports the book; device 1's user retitles it; device 2 imports the record again,
/// which now carries a year, having received the retitling or not. Devices 0 and 1 meanwhile
/// import other books. A value written over with the value it already holds sends nothing, so
/// a whole rewrite undoes the user's edit only on a device that has received it.
#[tokio::test]
async fn a_reimport_overwrites_a_received_user_edit_unless_it_writes_only_where_the_source_moved() {
    for how in [Reimport::Whole, Reimport::WhereTheSourceMoved] {
        for seen in [false, true] {
            for order @ [a, b, c] in ORDERS {
                let at = format!("{how:?}, edit seen {seen}, order {order:?}");
                let server = TestServer::new();
                server.page_batches(1);
                let mut d = library_of(&server, 3, &SCHEMA, &registry()).await;
                import(&mut d[0], U[0], Some(ISBN), None, "Middlemarch").await;
                settle(&mut d, &server).await.unwrap();
                later().await;
                run(
                    &mut d[1],
                    &[format!(
                        "UPDATE books SET title = 'Middlemarch, a Study of Provincial Life'
                          WHERE isbn = '{ISBN}'"
                    )],
                )
                .await;
                if seen {
                    d[1].sync(&server).await.unwrap();
                    d[2].sync(&server).await.unwrap();
                }
                later().await;
                reimport(&mut d[2], how).await;
                import(&mut d[0], OTHER, Some("9780141439518"), None, "Adam Bede").await;
                import(&mut d[1], THIRD, Some("9780140434354"), None, "Felix Holt").await;

                lose_reply(&mut d[a], &server).await;
                for i in [b, c, a] {
                    d[i].sync(&server).await.unwrap();
                }
                finish(&mut d, &server).await;
                let kept = matches!(how, Reimport::WhereTheSourceMoved) || !seen;
                let title = if kept {
                    "Middlemarch, a Study of Provincial Life"
                } else {
                    "Middlemarch"
                };
                for (i, device) in d.iter_mut().enumerate() {
                    assert_eq!(
                        books(device).await,
                        [
                            "9780140434354 - Felix Holt -".to_owned(),
                            "9780141439518 - Adam Bede -".to_owned(),
                            format!("{ISBN} - {title} 1871"),
                        ],
                        "{at}, device {i}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn a_table_outside_the_registry_is_never_sent() {
    let server = TestServer::new();
    let mut d = library_of(&server, 2, &SCHEMA, &registry()).await;
    run(
        &mut d[0],
        &[
            "INSERT INTO settings VALUES ('theme', 'only-on-this-device')".to_owned(),
            "INSERT INTO settings VALUES ('source-token', 'token-of-device-0')".to_owned(),
        ],
    )
    .await;
    import(&mut d[0], U[0], Some(ISBN), None, "Middlemarch").await;
    run(
        &mut d[0],
        &["UPDATE settings SET value = 'changed-on-this-device' WHERE key = 'theme'".to_owned()],
    )
    .await;
    finish(&mut d, &server).await;

    assert_eq!(books(&mut d[1]).await, [format!("{ISBN} - Middlemarch -")]);
    assert_eq!(
        strings(&mut d[1], "SELECT key FROM settings").await,
        Vec::<String>::new()
    );
    let keys = d[0].credentials.library().clone();
    let sent = format!("{:?}", server.changes(&keys));
    assert!(sent.contains("Middlemarch"), "{sent}");
    for local in ["settings", "theme", "token-of-device-0", "this-device"] {
        assert!(!sent.contains(local), "{local} was sent: {sent}");
    }
    let rows: Vec<(String, String)> = query_as(AssertSqlSafe(
        "SELECT key, value FROM settings ORDER BY key".to_owned(),
    ))
    .fetch_all(&mut d[0].conn)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
}
