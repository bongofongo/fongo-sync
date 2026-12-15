//! A fixed three-member history. No reference view or evaluator predicts what must be sent.

use super::{ALIAS, Change, Collection, DELETED, Gid, Peer, Registry, Value, change};
use fongo_sync_sqlite::core::Strategy;
use std::collections::BTreeSet;

const SOURCE: Gid = Gid([1; 16]);
const RIVAL: Gid = Gid([2; 16]);
const LAST: Gid = Gid([3; 16]);
const SHELF: Gid = Gid([4; 16]);

async fn replica() -> Peer {
    let schema = &[
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, label INTEGER)",
        "CREATE TABLE books (id INTEGER PRIMARY KEY,
            shelf INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
            isbn INTEGER UNIQUE, title INTEGER, score INTEGER, x INTEGER, y INTEGER)",
    ];
    let registry = Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("label"),
        Collection::minted("books", "books", "id")
            .owner("shelf", "shelves")
            .field("isbn")
            .identity(&["isbn"])
            .field("title")
            .field_with("score", Strategy::Max)
            .field("x")
            .field("y")
            .together(&["x", "y"]),
    ])
    .unwrap();
    Peer::new(schema, registry).await
}

fn title_on(book: Gid) -> Change {
    let mut title = change("books", book, "title", Value::Int(6), 40);
    title.clock.counter = 7;
    title
}

fn initial() -> Vec<Change> {
    let mut changes = Vec::new();
    for (book, shelf, at) in [
        (SOURCE, SHELF, 10),
        (RIVAL, Gid([5; 16]), 20),
        (LAST, Gid([6; 16]), 30),
    ] {
        changes.extend([
            change("shelves", shelf, DELETED, Value::Int(0), at - 1),
            change("shelves", shelf, "label", Value::Int(at as i64), at - 1),
            change("books", book, DELETED, Value::Int(0), at),
            change("books", book, "shelf", Value::Ref(shelf), at),
            change("books", book, "isbn", Value::Int(7), at),
            change(
                "books",
                book,
                "score",
                Value::Int(if book == SOURCE { 9 } else { 5 }),
                at,
            ),
        ]);
        if book != SOURCE {
            changes.extend([
                change("books", book, ALIAS, Value::Ref(SOURCE), at + 1),
                change("books", book, "title", Value::Int(2), at),
                change("books", book, "x", Value::Int(4), at),
                change("books", book, "y", Value::Int(4), at),
            ]);
        }
    }
    changes.extend([
        title_on(SOURCE),
        // A winning owner still stays on its member.
        change("books", SOURCE, "shelf", Value::Ref(SHELF), 42),
        change("books", SOURCE, "x", Value::Int(7), 41),
        change("books", SOURCE, "y", Value::Null, 41),
    ]);
    changes
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum Event {
    LoseShelf,
    DeleteSource,
    EditRival,
    DeleteRival,
}
use Event::*;

impl Event {
    fn write(self) -> Change {
        match self {
            LoseShelf => change("shelves", SHELF, DELETED, Value::Int(1), 52),
            DeleteSource => change("books", SOURCE, DELETED, Value::Int(1), 53),
            EditRival => change("books", RIVAL, "title", Value::Int(8), 50),
            DeleteRival => change("books", RIVAL, DELETED, Value::Int(1), 51),
        }
    }
}

#[derive(Default)]
struct History {
    seen: BTreeSet<Event>,
    title: bool,
    score_and_pair: bool,
}

impl History {
    fn rival_leads(&self) -> bool {
        self.seen.contains(&EditRival) && !self.seen.contains(&DeleteRival)
    }

    fn receive(&mut self, batch: &[Event]) -> Vec<Change> {
        let rival_led = self.rival_leads();
        self.seen.extend(batch);
        if !batch.contains(&LoseShelf) || self.seen.contains(&DeleteSource) {
            return vec![];
        }
        // The source must have held the shown title before the loss and must still
        // beat the survivors at the end of this batch. Its score and pair always win.
        self.title = !rival_led && !self.rival_leads();
        self.score_and_pair = true;
        let mut due = Vec::new();
        for book in [RIVAL, LAST] {
            if book == RIVAL && self.seen.contains(&DeleteRival) {
                continue;
            }
            if self.title {
                due.push(title_on(book));
            }
            due.extend([
                change("books", book, "score", Value::Int(9), 10),
                change("books", book, "x", Value::Int(7), 41),
                change("books", book, "y", Value::Null, 41),
            ]);
        }
        due
    }

    async fn check(&self, peer: &mut Peer, schedule: &[Vec<Event>]) {
        let source = !self.seen.contains(&LoseShelf) && !self.seen.contains(&DeleteSource);
        let shelf = if source { 10 } else { 30 };
        let title = if self.rival_leads() {
            8
        } else if source || self.title {
            6
        } else {
            2
        };
        let (score, x, y) = if source || self.score_and_pair {
            (9, 7, None)
        } else {
            (5, 4, Some(4))
        };
        let rows: Vec<(i64, i64, i64, i64, i64, Option<i64>)> = sqlx::query_as(
            "SELECT label, isbn, title, score, x, y FROM books JOIN shelves ON shelf = shelves.id",
        )
        .fetch_all(&mut peer.conn)
        .await
        .unwrap();
        assert_eq!(
            rows,
            [(shelf, 7, title, score, x, y)],
            "{schedule:?} after {:?}",
            self.seen
        );
    }
}

async fn deliver(peer: &mut Peer, batch: &[Change], mut due: Vec<Change>, schedule: &[Vec<Event>]) {
    peer.replica.apply(&mut peer.conn, batch).await.unwrap();
    let mut out = peer.replica.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    out.changes.sort_by_key(|ch| (ch.gid, ch.field.clone()));
    due.sort_by_key(|ch| (ch.gid, ch.field.clone()));
    assert_eq!(out.changes, due, "{schedule:?} taking {batch:?}");
    peer.replica
        .acknowledge(&mut peer.conn, out.through)
        .await
        .unwrap();
}

async fn run(schedule: &[Vec<Event>]) {
    let mut peer = replica().await;
    let mut history = History::default();
    let mut all = initial();
    deliver(&mut peer, &all, vec![], schedule).await;
    history.check(&mut peer, schedule).await;
    let mut copies = Vec::new();
    for batch in schedule {
        let writes: Vec<_> = batch.iter().map(|e| e.write()).collect();
        let due = history.receive(batch);
        deliver(&mut peer, &writes, due.clone(), schedule).await;
        history.check(&mut peer, schedule).await;
        deliver(&mut peer, &writes, vec![], schedule).await;
        history.check(&mut peer, schedule).await;
        copies.extend(due);
        all.extend(writes);
    }

    // A late replica sees both deletions together. It generates no copies. Once it
    // receives the first replica's copies, even in reverse order, it must agree.
    let mut late = replica().await;
    deliver(&mut late, &all, vec![], schedule).await;
    let mut together = History::default();
    assert!(
        together
            .receive(&[LoseShelf, DeleteSource, EditRival, DeleteRival])
            .is_empty()
    );
    together.check(&mut late, schedule).await;
    copies.reverse();
    deliver(&mut late, &copies, vec![], schedule).await;
    history.check(&mut late, schedule).await;

    all.extend(copies);
    for p in [&mut peer, &mut late] {
        let end = change("books", LAST, DELETED, Value::Int(1), 54);
        deliver(p, &[end], vec![], schedule).await;
        assert_eq!(p.int("SELECT count(*) FROM books").await, 0, "{schedule:?}");
        deliver(p, &all, vec![], schedule).await;
        assert_eq!(p.int("SELECT count(*) FROM books").await, 0, "{schedule:?}");
    }
}

#[tokio::test]
async fn transferred_writes_across_all_orders_and_batch_cuts() {
    let events = [LoseShelf, DeleteSource, EditRival, DeleteRival];
    let mut count = 0;
    for a in events {
        for b in events.into_iter().filter(|b| *b != a) {
            for c in events.into_iter().filter(|c| ![a, b].contains(c)) {
                let d = events.into_iter().find(|d| ![a, b, c].contains(d)).unwrap();
                for cuts in 0..8 {
                    let mut schedule = vec![vec![a]];
                    for (i, event) in [b, c, d].into_iter().enumerate() {
                        if cuts & (1 << i) != 0 {
                            schedule.push(vec![]);
                        }
                        schedule.last_mut().unwrap().push(event);
                    }
                    run(&schedule).await;
                    count += 1;
                }
            }
        }
    }
    assert_eq!(count, 192);
}
