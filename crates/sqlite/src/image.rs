//! A row's image, as stored: each field's name and value, exactly as the row held them.

use fongo_sync_core::model::Row;
use fongo_sync_core::{Change, Hlc, Value};

use crate::error::{Error, Result};
use crate::replica::same;

// A registry field is a plain identifier. These names cannot be application
// fields. A held upgrade keeps the field's clock alongside the local image,
// and its shared value only where that differs (for example a reference).
const CLOCK: &str = "$clock:";
const LOCAL: &str = "$local:";
const SHARED: &str = "$shared:";
const PINNED: &str = "$pinned:";
// The field holds what a trigger of the application's, or a foreign key's action, put there while
// the kernel applied: neither received nor the user's.
const STRAY: &str = "$stray:";
// What a field that reports conflicts showed where the image has gone on to a value the row does
// not show, for a write of the application's that waits.
const SHOWN: &str = "$shown:";
// What the row holds of the field was found there when the registry gained the field, where a value
// from elsewhere, written at the clock kept here, already stood for it: whichever is written next
// takes the other's place.
const GAVE: &str = "$gave:";
// What a held upgrade is to record of the field came of a register, and was not found in the row.
const HELD: &str = "$held:";
// A trigger replaces the sequence number when the application edits the row.
// Until then this mark only asks the kernel to retry an upgrade.
pub(crate) const RETRY: &str = "$retry";

pub(crate) fn deferred(row: &Row) -> impl Iterator<Item = &str> {
    row.keys().map_while(|k| k.strip_prefix(CLOCK))
}

pub(crate) fn defer(row: &mut Row, changes: &[Change]) {
    for ch in changes {
        row.insert(
            format!("{CLOCK}{}", ch.field),
            Value::Text(ch.clock.encode()),
        );
        let shared = format!("{SHARED}{}", ch.field);
        if row.get(&ch.field).is_some_and(|v| same(v, &ch.value)) {
            row.remove(&shared);
        } else {
            row.insert(shared, ch.value.clone());
        }
    }
}

pub(crate) fn pending(row: &Row, field: &str) -> Result<Option<(Value, Hlc)>> {
    let Some(clock) = row.get(&format!("{CLOCK}{field}")) else {
        return Ok(None);
    };
    let clock = crate::store::as_clock(clock)?;
    let value = row
        .get(&format!("{SHARED}{field}"))
        .or_else(|| row.get(field))
        .ok_or_else(|| Error::Corrupt("a deferred field has no value".into()))?;
    Ok(Some((value.clone(), clock)))
}

/// A new local baseline can replace the image's only copy of a value that
/// still has to be sent. Keep that value apart from what the row shows.
pub(crate) fn baseline(row: &mut Row, field: &str, shown: Value) -> Result<Option<Value>> {
    let pending = pending(row, field)?.map(|(value, _)| value);
    if let Some(value) = &pending {
        row.insert(format!("{SHARED}{field}"), value.clone());
        row.insert(format!("{PINNED}{field}"), Value::Null);
    }
    row.insert(field.into(), shown);
    Ok(pending)
}

/// Has the image hold `value` for `field`, which the row does not show, noting what it last did.
pub(crate) fn pass_over(row: &mut Row, field: &str, value: Value) {
    let shown = row.insert(field.into(), value).unwrap_or(Value::Null);
    row.entry(format!("{SHOWN}{field}")).or_insert(shown);
}

/// Forgets what [`pass_over`] noted, as the kernel writes the field.
pub(crate) fn clear_shown(row: &mut Row, field: &str) {
    row.remove(&format!("{SHOWN}{field}"));
}

/// What the row showed of `field` before the application's write.
pub(crate) fn shown<'a>(row: &'a Row, field: &str) -> Option<&'a Value> {
    row.get(&format!("{SHOWN}{field}"))
        .or_else(|| row.get(field))
}

/// Notes that what the image holds of `field` came of neither the user nor a merge.
pub(crate) fn mark_stray(row: &mut Row, field: &str) {
    row.insert(format!("{STRAY}{field}"), Value::Null);
}

/// Whether [`mark_stray`] noted `field`.
pub(crate) fn is_stray(row: &Row, field: &str) -> bool {
    row.contains_key(&format!("{STRAY}{field}"))
}

/// Forgets what [`mark_stray`] noted, as the kernel writes the field.
pub(crate) fn clear_stray(row: &mut Row, field: &str) {
    row.remove(&format!("{STRAY}{field}"));
}

/// The fields [`mark_stray`] noted that `now`, the row, still holds as the image does.
pub(crate) fn strays<'a>(image: &'a Row, now: &'a Row) -> impl Iterator<Item = &'a str> {
    image
        .keys()
        .filter_map(|k| k.strip_prefix(STRAY))
        .filter(|f| {
            image
                .get(*f)
                .zip(now.get(*f))
                .is_some_and(|(a, b)| same(a, b))
        })
}

/// Notes, in what is kept of a row a trigger of the application's made, that the user kept what it
/// holds of `field` on resuming.
pub(crate) fn mark_kept(row: &mut Row, field: &str) {
    row.insert(format!("{PINNED}{field}"), Value::Null);
}

/// Whether [`mark_kept`] noted `field`.
pub(crate) fn kept(row: &Row, field: &str) -> bool {
    row.contains_key(&format!("{PINNED}{field}"))
}

/// Notes that the value found in `field` is to give way to one from elsewhere, written at `clock`.
pub(crate) fn mark_gave(row: &mut Row, field: &str, clock: &Hlc) {
    row.insert(format!("{GAVE}{field}"), Value::Text(clock.encode()));
}

/// The clock [`mark_gave`] noted of `field`.
pub(crate) fn gave_way_to(row: &Row, field: &str) -> Result<Option<Hlc>> {
    let clock = row.get(&format!("{GAVE}{field}"));
    clock.map(crate::store::as_clock).transpose()
}

/// Forgets it, as the kernel writes the field.
pub(crate) fn clear_gave(row: &mut Row, field: &str) {
    row.remove(&format!("{GAVE}{field}"));
}

/// Has `row` note of `field` what [`mark_gave`] noted in `before`.
pub(crate) fn keep_gave(row: &mut Row, before: &Row, field: &str) {
    let name = format!("{GAVE}{field}");
    if let Some(clock) = before.get(&name) {
        row.insert(name, clock.clone());
    }
}

/// The fields [`mark_gave`] noted.
pub(crate) fn gave(row: &Row) -> impl Iterator<Item = &str> {
    row.keys().filter_map(|k| k.strip_prefix(GAVE))
}

/// Notes whether what [`defer`] keeps of `field` came of a register.
pub(crate) fn mark_held(row: &mut Row, field: &str, held: bool) {
    if held {
        row.insert(format!("{HELD}{field}"), Value::Null);
    } else {
        row.remove(&format!("{HELD}{field}"));
    }
}

pub(crate) fn held(row: &Row, field: &str) -> bool {
    row.contains_key(&format!("{HELD}{field}"))
}

/// The longest value of `row`, the row at `key` of `collection` or its image, and about how many
/// bytes the kernel's longest record of the row takes, where SQLite stores no more than `limit`: it
/// holds the names, the key and what the kernel notes beside each field too, so the row itself may
/// fit in its table.
pub(crate) fn too_long(
    collection: &str,
    key: &str,
    row: &Row,
    limit: usize,
) -> Option<(String, usize)> {
    let long = |v: &Value| match v {
        Value::Text(t) => t.len(),
        Value::Blob(b) => b.len(),
        _ => 0,
    };
    let each = row.iter().map(|(f, v)| long(v) + 2 * f.len() + 40);
    let bytes = each.sum::<usize>() + collection.len() + key.len() + 500;
    let longest = row.iter().rev().max_by_key(|(_, v)| long(v))?;
    (bytes >= limit).then(|| (longest.0.clone(), bytes))
}

pub(crate) fn encode(row: &Row) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(row.len() as u32).to_be_bytes());
    let holding = deferred(row).next().is_some();
    for (field, value) in row {
        // Older readers see a found value as uncollected. A local baseline
        // must keep its ordinary name so they never send it as an edit.
        if holding
            && row.contains_key(&format!("{CLOCK}{field}"))
            && !row.contains_key(&format!("{PINNED}{field}"))
        {
            put(&mut out, format!("{LOCAL}{field}").as_bytes());
        } else {
            put(&mut out, field.as_bytes());
        }
        let (tag, bytes): (u8, Vec<u8>) = match value {
            Value::Null => (0, Vec::new()),
            Value::Int(v) => (1, v.to_be_bytes().to_vec()),
            Value::Real(v) => (2, v.to_bits().to_be_bytes().to_vec()),
            Value::Text(v) => (3, v.as_bytes().to_vec()),
            Value::Blob(v) => (4, v.clone()),
            Value::Ref(v) => (5, v.0.to_vec()),
        };
        out.push(tag);
        put(&mut out, &bytes);
    }
    out
}

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.0.len() < n {
            return Err(Error::Corrupt("an image is cut short".into()));
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }

    fn len(&mut self) -> Result<usize> {
        let bytes = self.take(4)?;
        Ok(u32::from_be_bytes(bytes.try_into().expect("four bytes")) as usize)
    }

    fn chunk(&mut self) -> Result<&'a [u8]> {
        let n = self.len()?;
        self.take(n)
    }
}

pub(crate) fn decode(bytes: &[u8]) -> Result<Row> {
    let mut r = Reader(bytes);
    let n = r.len()?;
    let mut row = Row::new();
    let bad = || Error::Corrupt("an image holds a bad value".into());
    for _ in 0..n {
        let field = String::from_utf8(r.chunk()?.to_vec()).map_err(|_| bad())?;
        let tag = r.take(1)?[0];
        let bytes = r.chunk()?;
        let eight = || <[u8; 8]>::try_from(bytes).map_err(|_| bad());
        let value = match tag {
            0 => Value::Null,
            1 => Value::Int(i64::from_be_bytes(eight()?)),
            2 => Value::Real(f64::from_bits(u64::from_be_bytes(eight()?))),
            3 => Value::Text(String::from_utf8(bytes.to_vec()).map_err(|_| bad())?),
            4 => Value::Blob(bytes.to_vec()),
            5 => Value::Ref(fongo_sync_core::Gid::from_slice(bytes).ok_or_else(bad)?),
            _ => return Err(bad()),
        };
        let field = field
            .strip_prefix(LOCAL)
            .map(str::to_string)
            .unwrap_or(field);
        row.insert(field, value);
    }
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fongo_sync_core::Gid;

    #[test]
    fn a_deferred_reference_keeps_the_local_id_and_the_original_shared_value() {
        let mut row = Row::from([("owner".to_string(), Value::Int(3))]);
        let change = Change {
            collection: "items".into(),
            field: "owner".into(),
            value: Value::Ref(Gid([1; 16])),
            gid: Gid([2; 16]),
            clock: Hlc::zero(Gid([3; 16])),
        };
        defer(&mut row, std::slice::from_ref(&change));
        let back = decode(&encode(&row)).unwrap();
        assert_eq!(back, row);
        assert_eq!(back["owner"], Value::Int(3));
        assert_eq!(
            pending(&back, "owner").unwrap(),
            Some((change.value, change.clock))
        );
        assert_eq!(pending(&back, "title").unwrap(), None);
    }

    #[test]
    fn a_baseline_keeps_its_field_name_for_readers_before_deferred_upgrades() {
        let mut row = Row::from([("title".to_string(), Value::Text("found".into()))]);
        let clock = Hlc::zero(Gid([1; 16]));
        row.insert(format!("{CLOCK}title"), Value::Text(clock.encode()));
        let hidden = b"$local:title";
        assert!(encode(&row).windows(hidden.len()).any(|w| w == hidden));
        baseline(&mut row, "title", Value::Text("local".into())).unwrap();
        let bytes = encode(&row);
        assert!(!bytes.windows(hidden.len()).any(|w| w == hidden));
        let back = decode(&bytes).unwrap();
        assert_eq!(back["title"], Value::Text("local".into()));
        assert_eq!(
            pending(&back, "title").unwrap(),
            Some((Value::Text("found".into()), clock))
        );
    }

    #[test]
    fn an_image_round_trips() {
        let row: Row = [
            ("a".to_string(), Value::Null),
            ("b".to_string(), Value::Int(-3)),
            ("c".to_string(), Value::Real(f64::NAN)),
            ("d".to_string(), Value::Text("é".into())),
            ("e".to_string(), Value::Blob(vec![])),
            ("f".to_string(), Value::Ref(fongo_sync_core::Gid([7; 16]))),
        ]
        .into();
        let back = decode(&encode(&row)).unwrap();
        assert_eq!(back.len(), row.len());
        for (k, v) in &row {
            assert_eq!(v.total_cmp(&back[k]), std::cmp::Ordering::Equal);
        }
        assert!(decode(&encode(&row)[..5]).is_err());
    }
}
