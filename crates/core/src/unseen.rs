//! What an upgrade says of a field it draws into a set of fields that change together and has seen
//! no value for, and what a replica does when such a value arrives.
//!
//! An upgrade that draws a set anew records the set again at one clock. It leaves out a field no
//! change it holds writes, since a NULL there would beat a value written earlier and not yet
//! delivered, and notes beside the set that it had not seen it ([`note`]). The note is a change
//! to a field no registry can declare, so every replica keeps it and none shows it, builds that
//! know nothing of notes included.
//!
//! A replica that holds the note, the write it speaks of as the set's latest, and an older value
//! of the field records the set again just past that write with the value in it ([`Refill`]), as
//! the upgrade would have had it held the value. `model::view` knows nothing of notes.

use crate::change::{Change, wins};
use crate::clock::Hlc;
use crate::eval::{Session, Target, Undetermined};
use crate::plan::FieldEdit;
use crate::source::Source;
use crate::value::{Gid, Value};

const UNSEEN: &str = "$unseen.";

/// The field that holds the note for `field`. [`crate::model::Schema::check`] refuses a declared
/// field whose name begins with `$`, so none can take its place.
pub fn unseen(field: &str) -> String {
    format!("{UNSEEN}{field}")
}

/// The field `name` is the note for, if it is one.
pub fn noted(name: &str) -> Option<&str> {
    name.strip_prefix(UNSEEN)
}

/// The note that whoever wrote or recorded the set at `at` had seen no value of `field`. It says
/// nothing of any other write to the set, so a later one leaves it without effect.
pub fn note(collection: &str, gid: Gid, field: &str, at: Hlc, clock: Hlc) -> Change {
    Change {
        collection: collection.to_owned(),
        gid,
        field: unseen(field),
        value: Value::Text(at.encode()),
        clock,
    }
}

/// A set to record again, just past `at`, its latest write.
#[derive(Debug, Clone, PartialEq)]
pub struct Refill {
    pub at: Hlc,
    /// The set's fields with a value: those of the write at `at`, and the older ones it had not
    /// seen.
    pub edits: Vec<FieldEdit>,
    /// The set's fields still unseen, to be noted again.
    pub unseen: Vec<String>,
}

impl<S: Source> Session<'_, S> {
    /// The sets of `target` whose latest write is noted not to have seen a field that a live
    /// member holds an older value of. A set with a field neither written at that clock nor
    /// noted may have part of the write still on its way, and waits.
    ///
    /// Reads only what [`Session::target`] already fetched of the live members.
    pub fn refills(&mut self, target: &Target) -> Result<Vec<Refill>, Undetermined> {
        let schema = self.schema;
        let Some(coll) = schema.collection(&target.collection) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        if coll.together.is_empty() || !self.any_noted(&target.live)? {
            return Ok(out);
        }
        for set in &coll.together {
            let mut best: Option<(Hlc, Gid)> = None;
            for &m in &target.live {
                for f in set {
                    if let Some((_, k)) = self.register(m, f)?
                        && best.is_none_or(|(held, _)| k > held)
                    {
                        best = Some((k, m));
                    }
                }
            }
            let Some((at, m)) = best else {
                continue;
            };
            let said = Value::Text(at.encode());
            let (mut edits, mut missing, mut filled, mut whole) =
                (Vec::new(), Vec::new(), false, true);
            for f in set {
                if let Some((v, k)) = self.register(m, f)?
                    && k == at
                {
                    edits.push(FieldEdit::Set(f.clone(), v));
                    continue;
                }
                let name = unseen(f);
                if self.register(m, &name)?.is_none_or(|(v, _)| v != said) {
                    whole = false;
                    break;
                }
                let mut held: Option<(Value, Hlc)> = None;
                for &o in &target.live {
                    if self.register(o, &name)?.is_some_and(|(v, _)| v == said)
                        && let Some((v, k)) = self.register(o, f)?
                        && wins(
                            crate::Strategy::Lww,
                            held.as_ref().map(|(v, k)| (v, k)),
                            &v,
                            &k,
                        )
                    {
                        held = Some((v, k));
                    }
                }
                match held {
                    Some((v, _)) if v != Value::Null => {
                        filled = true;
                        edits.push(FieldEdit::Set(f.clone(), v));
                    }
                    _ => missing.push(f.clone()),
                }
            }
            if whole && filled {
                out.push(Refill {
                    at,
                    edits,
                    unseen: missing,
                });
            }
        }
        Ok(out)
    }
}
