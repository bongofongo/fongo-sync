//! Every transaction this crate begins says whether it writes: it begins with `begin::writing`,
//! which takes the write lock first, or with `begin::reading`, for one that only reads. SQLite
//! calls no busy handler where a transaction that has read would begin to write, so a deferred
//! transaction that writes fails at once while another connection writes, where one that took
//! the lock first waits. Only the lines below begin otherwise, each for the reason given.

use std::path::Path;

const ALLOWED: &[(&str, &str, &str)] = &[
    (
        "begin.rs",
        "return Ok(conn.begin().await?);",
        "`writing` inside a transaction already open: a savepoint of it",
    ),
    (
        "begin.rs",
        "Ok(conn.begin_with(\"BEGIN IMMEDIATE\").await?)",
        "`writing`",
    ),
    ("begin.rs", "Ok(conn.begin().await?)", "`reading`"),
    (
        "sync.rs",
        "let _ = sqlx::query(\"BEGIN\").execute(&mut *tx).await;",
        "`abandon` opens a transaction only for the rollback sqlx makes on drop to end",
    ),
    (
        "sync.rs",
        "\"SAVEPOINT fongo_client_watch\",",
        "`begin_watch` marks a step inside a sync's own transaction, which began writing",
    ),
];

/// Whether `line` may begin a transaction.
fn begins(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    [
        ".begin()",
        "begin_with(",
        "\"begin",
        "savepoint",
        "::begin(",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn sources(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn every_transaction_says_whether_it_writes() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    sources(&src, &mut files);
    let mut found = Vec::new();
    let mut allowed_seen = vec![false; ALLOWED.len()];
    for path in files {
        let name = path.file_name().unwrap().to_str().unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        for (n, line) in text.lines().enumerate() {
            let code = line.trim();
            if code.starts_with("//") || !begins(code) {
                continue;
            }
            match ALLOWED
                .iter()
                .position(|(file, allowed, _)| *file == name && *allowed == code)
            {
                Some(i) => allowed_seen[i] = true,
                None => found.push(format!("{}:{}: {code}", name, n + 1)),
            }
        }
    }
    assert!(
        found.is_empty(),
        "begin these with `begin::writing`, or `begin::reading` if they only read:\n{}",
        found.join("\n")
    );
    let stale: Vec<_> = ALLOWED
        .iter()
        .zip(allowed_seen)
        .filter(|(_, seen)| !seen)
        .map(|((file, line, _), _)| format!("{file}: {line}"))
        .collect();
    assert!(stale.is_empty(), "allowed lines no longer there: {stale:?}");
}
