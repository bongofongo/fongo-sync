//! Every pragma read as a table in the sources of the workspace's crates is named in `main` and
//! asked of `main`, as each runs on an application's database: a temporary object of a pragma's
//! name takes the place of the bare name, and a pragma asked of no schema lists a temporary table
//! of the name it is given. `pragma_table_list` takes no schema; its one reader keeps the rows of
//! `main`. `pragma_foreign_keys` is a setting of the connection and takes no argument at all, so it
//! is only named in `main`.

use std::path::{Path, PathBuf};

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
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
fn every_pragma_read_as_a_table_is_named_in_main_and_asked_of_main() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let manifest = std::fs::read_to_string(workspace.join("Cargo.toml")).unwrap();
    let members = manifest
        .lines()
        .find_map(|l| l.trim().strip_prefix("members = ["))
        .expect("the workspace's members on one line");
    let mut files = Vec::new();
    let mut crates = 0;
    for member in members.trim_end_matches(']').split(',') {
        let member = member.trim().trim_matches('"');
        if !member.is_empty() {
            crates += 1;
            sources(&workspace.join(member).join("src"), &mut files);
        }
    }
    assert!(crates >= 7, "the scan read {crates} crates");
    let mut found = Vec::new();
    let mut seen = 0;
    for path in files {
        let text = std::fs::read_to_string(&path).unwrap();
        for (at, _) in text.match_indices("pragma_") {
            seen += 1;
            let rest = &text[at..];
            let call = &rest[..rest.find(')').map_or(rest.len(), |end| end + 1)];
            let named = text[..at].ends_with("main.");
            let name = rest
                .split(|c: char| c != '_' && !c.is_ascii_alphanumeric())
                .next();
            let asked = matches!(name, Some("pragma_table_list" | "pragma_foreign_keys"))
                || call.ends_with(", 'main')");
            if !(named && asked) {
                let line = text[..at].lines().count();
                found.push(format!("{}:{line}: {call}", path.display()));
            }
        }
    }
    assert!(seen > 10, "the scan found {seen} pragmas");
    assert!(
        found.is_empty(),
        "name these `main.pragma_…(…, 'main')`:\n{}",
        found.join("\n")
    );
}
