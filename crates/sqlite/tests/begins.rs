//! Every transaction this crate begins says whether it writes: it runs in `Db::atomically_writing`,
//! which takes the write lock first, or in `Db::reading`, for one that only reads. SQLite calls no
//! busy handler where a transaction that has read would begin to write, so a deferred transaction
//! that writes fails at once while another connection writes, where one that took the lock first
//! waits. Only the lines below begin otherwise, each for the reason given.

use std::path::Path;

const ALLOWED: &[(&str, &str, &str)] = &[
    (
        "db.rs",
        "self.exec(\"SAVEPOINT fongo\", &[])?;",
        "`Db::atomically`, under `reading` and `atomically_writing`",
    ),
    (
        "db.rs",
        "self.exec(\"BEGIN IMMEDIATE\", &[])?;",
        "`atomically_writing`",
    ),
    (
        "db.rs",
        "let outcome = self.atomically(|db| {",
        "`atomically_writing`, inside a transaction already open or after `BEGIN IMMEDIATE`, and \
         starting again in the same transaction",
    ),
    (
        "db.rs",
        "self.exec(\"SAVEPOINT fongo_rehearsal\", &[])?;",
        "one write of an operation, made and undone, inside `atomically_writing`",
    ),
    (
        "db.rs",
        "self.exec(\"SAVEPOINT fongo_write\", &[])?;",
        "one write of an operation, inside `atomically_writing`",
    ),
    ("db.rs", "self.atomically(work)", "`reading`"),
    (
        "follow.rs",
        "db.exec(\"SAVEPOINT fongo_followed\", &[])?;",
        "`Replica::settle`: what an operation writes to bring rows to their targets, inside \
         `atomically_writing`",
    ),
    (
        "replica.rs",
        "db.exec(\"SAVEPOINT fongo_step\", &[])?;",
        "a step of a collect, inside `atomically_writing`",
    ),
    (
        "reconcile.rs",
        "cx.db.exec(\"SAVEPOINT fongo_around\", &[])?;",
        "`Around::begin`: some of the writes an operation makes to bring rows to their targets, \
         inside `atomically_writing`",
    ),
    (
        "reconcile.rs",
        "db.exec(\"SAVEPOINT fongo_unseen\", &[])?;",
        "`Replica::write_apart`: one write of an operation, inside `atomically_writing`",
    ),
    (
        "reconcile.rs",
        "db.exec(\"SAVEPOINT fongo_again\", &[])?;",
        "`Replica::write_apart`: one write of an operation, inside `atomically_writing`",
    ),
    (
        "reconcile.rs",
        "db.exec(\"SAVEPOINT fongo_handed\", &[])?;",
        "`Replica::take_over`: one write of an operation, inside `atomically_writing`",
    ),
    (
        "reconcile.rs",
        "None => Around::begin(cx, until, wrote)?,",
        "`Replica::reconcile`, which only operations inside `atomically_writing` run",
    ),
];

/// Whether `line` may begin a transaction.
fn begins(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    let call = lower.contains("::begin(") && !lower.contains("ctx::begin(");
    call || [
        ".begin()",
        "begin_with(",
        "\"begin",
        "savepoint",
        "atomically(",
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
        "run these in `Db::atomically_writing`, or `Db::reading` if they only read:\n{}",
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
