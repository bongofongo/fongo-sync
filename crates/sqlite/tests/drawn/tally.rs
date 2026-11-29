//! What the application's writes did. A write a constraint refuses is counted by its extended
//! result code; any other error is the generator's mistake and fails the case. After the last
//! case, floors on these counts turn a generator that stopped writing anything into a failure.

use std::collections::BTreeMap;
use std::fmt;

use sqlx::sqlite::SqliteQueryResult;

use super::ops::WriteKind;

/// SQLite's primary result code for a refused constraint; extended codes keep it in their low byte.
const SQLITE_CONSTRAINT: i32 = 19;

/// Each path a test asks for is reached in at least this many cases.
const PATH_CASES: usize = 3;
const SQLITE_CONSTRAINT_TRIGGER: i32 = 1811;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Done,
    NoOp,
    Refused(i32),
}

/// What a statement the application ran came to, or the error that fails the case.
pub fn classify(
    result: Result<SqliteQueryResult, sqlx::Error>,
    sql: &str,
) -> Result<Outcome, String> {
    match result {
        Ok(done) if done.rows_affected() > 0 => Ok(Outcome::Done),
        Ok(_) => Ok(Outcome::NoOp),
        Err(sqlx::Error::Database(e)) => {
            let code: Option<i32> = e.code().and_then(|c| c.parse().ok());
            match code {
                // A RAISE in a trigger is the kernel's, never the application's.
                Some(SQLITE_CONSTRAINT_TRIGGER) => Err(format!("{sql}\nrefused by a trigger: {e}")),
                Some(code) if code & 0xff == SQLITE_CONSTRAINT => Ok(Outcome::Refused(code)),
                _ => Err(format!(
                    "{sql}\nfailed, not by a constraint: {e} (code {code:?})"
                )),
            }
        }
        Err(e) => Err(format!("{sql}\nfailed: {e}")),
    }
}

#[derive(Debug, Clone, Default)]
pub struct Kind {
    /// Cases whose spec allowed this kind of write.
    pub possible: usize,
    /// Writes drawn of this kind that the spec allowed.
    pub drawn: usize,
    /// Of those, writes that found no row to write to.
    pub skipped: usize,
    /// Writes at least one of whose statements changed a row.
    pub done: usize,
    pub statements: usize,
    pub statements_done: usize,
    pub noop: usize,
    pub refused: BTreeMap<i32, usize>,
}

#[derive(Debug, Clone, Default)]
pub struct Tally {
    pub cases: usize,
    pub kinds: BTreeMap<WriteKind, Kind>,
    /// Kernel paths each case reached, by name, counted in cases.
    pub reached: BTreeMap<&'static str, usize>,
    /// The same, counted only in cases of a drawn shape, not the focused one.
    pub reached_drawn: BTreeMap<&'static str, usize>,
    /// Whether the case under way is of the focused shape.
    pub focused: bool,
    pub focused_cases: usize,
    /// Groups the intent ledger checked, and how often each of its rules applied, for reading.
    pub groups: usize,
    pub exempted: BTreeMap<&'static str, usize>,
}

impl Tally {
    pub fn case(&mut self, possible: &[WriteKind]) {
        self.cases += 1;
        for k in possible {
            self.kinds.entry(*k).or_default().possible += 1;
        }
    }

    pub fn kind(&mut self, kind: WriteKind) -> &mut Kind {
        self.kinds.entry(kind).or_default()
    }

    pub fn statement(&mut self, kind: WriteKind, outcome: Outcome) {
        let k = self.kind(kind);
        k.statements += 1;
        match outcome {
            Outcome::Done => k.statements_done += 1,
            Outcome::NoOp => k.noop += 1,
            Outcome::Refused(code) => *k.refused.entry(code).or_default() += 1,
        }
    }

    /// Records that this case reached `what`; added up over cases, it counts cases.
    pub fn reach(&mut self, what: &'static str) {
        self.reached.insert(what, 1);
        if !self.focused {
            self.reached_drawn.insert(what, 1);
        }
    }

    pub fn add(&mut self, other: &Tally) {
        self.cases += other.cases;
        self.focused_cases += other.focused_cases + usize::from(other.focused);
        for (kind, k) in &other.kinds {
            let mine = self.kinds.entry(*kind).or_default();
            mine.possible += k.possible;
            mine.drawn += k.drawn;
            mine.skipped += k.skipped;
            mine.done += k.done;
            mine.statements += k.statements;
            mine.statements_done += k.statements_done;
            mine.noop += k.noop;
            for (code, n) in &k.refused {
                *mine.refused.entry(*code).or_default() += n;
            }
        }
        for (what, n) in &other.reached {
            *self.reached.entry(what).or_default() += n;
        }
        for (what, n) in &other.reached_drawn {
            *self.reached_drawn.entry(what).or_default() += n;
        }
        self.groups += other.groups;
        for (what, n) in &other.exempted {
            *self.exempted.entry(what).or_default() += n;
        }
    }

    /// Every kind of write the specs allowed was done at least once per `per` cases that
    /// allowed it, at least `share` of all statements changed a row; each path in `paths` was
    /// reached in `PATH_CASES` cases of a drawn shape, each in `mixed` in that many cases and in
    /// one of a drawn shape, and each in `focused` in that many cases.
    pub fn floors(
        &self,
        per: usize,
        share: f64,
        paths: &[&str],
        mixed: &[&str],
        focused: &[&str],
    ) -> Result<(), String> {
        let mut wrong = Vec::new();
        for (kind, k) in &self.kinds {
            if k.possible > 0 && k.done * per < k.possible {
                wrong.push(format!(
                    "{kind:?} done {} times in {} cases that allowed it",
                    k.done, k.possible
                ));
            }
        }
        let statements: usize = self.kinds.values().map(|k| k.statements).sum();
        let done: usize = self.kinds.values().map(|k| k.statements_done).sum();
        if (done as f64) < share * statements as f64 {
            wrong.push(format!("{done} of {statements} statements changed a row"));
        }
        for path in paths {
            let n = self.reached_drawn.get(path).copied().unwrap_or(0);
            if n < PATH_CASES {
                wrong.push(format!(
                    "{n} cases of a drawn shape reached {path}, fewer than {PATH_CASES}"
                ));
            }
        }
        for path in mixed.iter().chain(focused) {
            let n = self.reached.get(path).copied().unwrap_or(0);
            if n < PATH_CASES {
                wrong.push(format!("{n} cases reached {path}, fewer than {PATH_CASES}"));
            }
        }
        for path in mixed {
            if self.reached_drawn.get(path).copied().unwrap_or(0) == 0 {
                wrong.push(format!("no case of a drawn shape reached {path}"));
            }
        }
        if wrong.is_empty() {
            Ok(())
        } else {
            Err(format!("{}\n{self}", wrong.join("\n")))
        }
    }
}

impl fmt::Display for Tally {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "{} cases, {} of the focused shape",
            self.cases, self.focused_cases
        )?;
        writeln!(
            f,
            "{:<14}{:>9}{:>7}{:>8}{:>6}{:>7}{:>6}{:>6}  refused by code",
            "kind", "possible", "drawn", "skipped", "done", "stmts", "done", "noop"
        )?;
        for (kind, k) in &self.kinds {
            writeln!(
                f,
                "{:<14}{:>9}{:>7}{:>8}{:>6}{:>7}{:>6}{:>6}  {:?}",
                format!("{kind:?}"),
                k.possible,
                k.drawn,
                k.skipped,
                k.done,
                k.statements,
                k.statements_done,
                k.noop,
                k.refused
            )?;
        }
        writeln!(f, "reached (cases): {:?}", self.reached)?;
        writeln!(
            f,
            "reached (cases of a drawn shape): {:?}",
            self.reached_drawn
        )?;
        write!(
            f,
            "ledger: {} groups checked; rules applied: {:?}",
            self.groups, self.exempted
        )
    }
}
