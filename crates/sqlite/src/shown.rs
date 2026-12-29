//! `Debug` of what the kernel reports, which applications log. A field's value is the user's, and so
//! is a row's key: a natural one holds values, and a report does not say which kind it is. So each
//! shows as its type and length, beside the names, the ids and the counts, which are not the
//! user's. The fields hold them whole, and [`Value`]'s own `Debug` shows them.

use std::fmt;

use fongo_sync_core::Value;

use crate::files::FileChanges;
use crate::replica::{
    Conflict, Declared, Held, SetConflict, SetField, TooLarge, Touched, Unsendable,
};

/// A value by its type, and its length where it has one. A reference is an id, and shows.
struct Kind<'a>(&'a Value);

impl fmt::Debug for Kind<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Value::Null => f.write_str("Null"),
            Value::Int(_) => f.write_str("Int(..)"),
            Value::Real(_) => f.write_str("Real(..)"),
            Value::Text(text) => write!(f, "Text({} bytes)", text.len()),
            Value::Blob(bytes) => write!(f, "Blob({} bytes)", bytes.len()),
            Value::Ref(gid) => write!(f, "Ref({gid:?})"),
        }
    }
}

/// A key by its length.
struct Length(usize);

impl fmt::Debug for Length {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "({} bytes)", self.0)
    }
}

fn key(key: &str) -> Length {
    Length(key.len())
}

fn some_key(at: &Option<String>) -> Option<Length> {
    at.as_deref().map(key)
}

impl fmt::Debug for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Conflict {
            collection,
            gid,
            key,
            field,
            base,
            local,
            remote,
            remote_won,
        } = self;
        f.debug_struct("Conflict")
            .field("collection", collection)
            .field("gid", gid)
            .field("key", &some_key(key))
            .field("field", field)
            .field("base", &base.as_ref().map(Kind))
            .field("local", &Kind(local))
            .field("remote", &Kind(remote))
            .field("remote_won", remote_won)
            .finish()
    }
}

impl fmt::Debug for SetConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let SetConflict {
            collection,
            gid,
            key,
            fields,
            remote_won,
        } = self;
        f.debug_struct("SetConflict")
            .field("collection", collection)
            .field("gid", gid)
            .field("key", &some_key(key))
            .field("fields", fields)
            .field("remote_won", remote_won)
            .finish()
    }
}

impl fmt::Debug for SetField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let SetField {
            field,
            base,
            local,
            remote,
        } = self;
        f.debug_struct("SetField")
            .field("field", field)
            .field("base", &base.as_ref().map(Kind))
            .field("local", &Kind(local))
            .field("remote", &Kind(remote))
            .finish()
    }
}

impl fmt::Debug for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Held {
            collection,
            gid,
            key,
            reason,
        } = self;
        f.debug_struct("Held")
            .field("collection", collection)
            .field("gid", gid)
            .field("key", &some_key(key))
            .field("reason", reason)
            .finish()
    }
}

impl fmt::Debug for Touched {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Touched {
            collection,
            key,
            gid,
            deleted,
        } = self;
        f.debug_struct("Touched")
            .field("collection", collection)
            .field("key", &self::key(key))
            .field("gid", gid)
            .field("deleted", deleted)
            .finish()
    }
}

impl fmt::Debug for TooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let TooLarge {
            collection,
            key,
            field,
            bytes,
            max,
        } = self;
        f.debug_struct("TooLarge")
            .field("collection", collection)
            .field("key", &self::key(key))
            .field("field", field)
            .field("bytes", bytes)
            .field("max", max)
            .finish()
    }
}

impl fmt::Debug for Unsendable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Unsendable {
            collection,
            key,
            key_bytes,
            why,
        } = self;
        f.debug_struct("Unsendable")
            .field("collection", collection)
            .field("key", &self::key(key))
            .field("key_bytes", &Length(key_bytes.len()))
            .field("why", why)
            .finish()
    }
}

impl fmt::Debug for Declared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Declared {
            kept,
            removed,
            touched,
            held,
            files,
        } = self;
        f.debug_struct("Declared")
            .field("kept", &key(kept))
            .field("removed", &some_key(removed))
            .field("touched", touched)
            .field("held", held)
            .field("files", files)
            .finish()
    }
}

impl fmt::Debug for FileChanges {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let FileChanges {
            added,
            automatic,
            dropped,
            not_references,
        } = self;
        let not: Vec<_> = not_references
            .iter()
            .map(|(collection, at, field)| (collection, key(at), field))
            .collect();
        f.debug_struct("FileChanges")
            .field("added", added)
            .field("automatic", automatic)
            .field("dropped", dropped)
            .field("not_references", &not)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use fongo_sync_core::{Gid, Value};

    use crate::{
        Applied, Collected, Conflict, FileChanges, Held, SetConflict, SetField, TooLarge, Touched,
        Unsendable, Unsent,
    };

    /// A value and a key a report holds are the user's, and an application logs its reports.
    #[test]
    fn the_debug_output_of_reports_hides_values_and_keys() {
        let secret = || Value::Text("s3cret-title".into());
        let key = || "[\"s3cret-title\"]".to_owned();
        let gid = Gid([0xab; 16]);
        let conflict = Conflict {
            collection: "books".into(),
            gid,
            key: Some(key()),
            field: "title".into(),
            base: Some(secret()),
            local: secret(),
            remote: Value::Int(987_654_321),
            remote_won: true,
        };
        let set = SetConflict {
            collection: "books".into(),
            gid,
            key: Some(key()),
            fields: vec![SetField {
                field: "title".into(),
                base: Some(secret()),
                local: secret(),
                remote: Value::Blob(b"s3cret-title".to_vec()),
            }],
            remote_won: true,
        };
        let held = Held {
            collection: "books".into(),
            gid,
            key: Some(key()),
            reason: None,
        };
        let touched = Touched {
            collection: "books".into(),
            key: key(),
            gid,
            deleted: false,
        };
        let too_large = TooLarge {
            collection: "books".into(),
            key: key(),
            field: "title".into(),
            bytes: 9,
            max: 8,
        };
        let unsendable = Unsendable {
            collection: "books".into(),
            key: key(),
            key_bytes: key().into_bytes(),
            why: Unsent::KeyNotUtf8,
        };
        let files = FileChanges {
            not_references: vec![("books".into(), key(), "title".into())],
            ..FileChanges::default()
        };
        let collected = Collected {
            touched: vec![touched.clone()],
            files: files.clone(),
            too_large: vec![too_large.clone()],
            unsendable: vec![unsendable.clone()],
            ..Collected::default()
        };
        let applied = Applied {
            conflicts: vec![conflict.clone()],
            set_conflicts: vec![set.clone()],
            held: vec![held.clone()],
            touched: vec![touched.clone()],
            files: files.clone(),
            too_large: vec![too_large.clone()],
            unsendable: vec![unsendable.clone()],
            ..Applied::default()
        };
        // The bytes of the title, as a list of them prints.
        let bytes = format!("{:?}", b"s3cret");
        let bytes = bytes.trim_matches(['[', ']']);
        for (plain, pretty) in [
            (format!("{conflict:?}"), format!("{conflict:#?}")),
            (format!("{set:?}"), format!("{set:#?}")),
            (format!("{held:?}"), format!("{held:#?}")),
            (format!("{touched:?}"), format!("{touched:#?}")),
            (format!("{too_large:?}"), format!("{too_large:#?}")),
            (format!("{unsendable:?}"), format!("{unsendable:#?}")),
            (format!("{files:?}"), format!("{files:#?}")),
            (format!("{collected:?}"), format!("{collected:#?}")),
            (format!("{applied:?}"), format!("{applied:#?}")),
        ] {
            for text in [&plain, &pretty] {
                assert!(!text.contains("s3cret"), "{text}");
                assert!(!text.contains("987654321"), "{text}");
                assert!(text.contains("\"books\""), "{text}");
            }
            assert!(!plain.contains(bytes), "{plain}");
        }
        let text = format!("{conflict:?}");
        for shown in ["\"title\"", "Text(12 bytes)", "Int(..)", "remote_won: true"] {
            assert!(text.contains(shown), "no {shown} in {text}");
        }
    }
}
