# Which writes survive an identity merge?

Suppose two devices independently add a book with the same ISBN on different
shelves. Once a replica joins the two records, it shows one row. Each member still
has its own id, owner and writes. The row can show the title from one member and
the shelf from the other.

Call the member with the winning title A and the other B. Assume B stays live,
neither title changes, and only A holds the winning title. A device that has yet
to learn about B can still delete A alone.

| What a replica holding the merged row receives | What it sends for the title |
| --- | --- |
| A direct deletion of A, then loss of A's shelf | Nothing |
| Both deletions in the same incoming batch | Nothing |
| Loss of A's shelf while A still holds the shown title, then a direct deletion of A | A copy on B at the original clock, made at the first step |

The copy is a write on B. Deleting A later cannot retract it. Deleting B too
leaves no row. Replaying the copy cannot make B live again. A deletion made on
a replica that knows both members as live can name both from the start.

A replica [collects local edits before applying an incoming batch](../crates/sqlite/src/replica.rs).
If it collects the loss of the shelf and then applies the direct deletion in a
single call, those are two steps in the table above.

## Replacing a row whose key references a parent

A natural key can contain a reference. If two parents merge, deleting and
reinserting their child at the same local key can derive a different global
id. [Recording the replacement](../crates/core/src/plan.rs) deletes the other
members of the old group at the creation clock. For an ordinary field left
NULL, a fresh id has no previous value to clear. A known id needs an explicit
NULL so its previous value stays gone. The natural-key test below checks
both cases with either child id sorting first.

## When two identity keys overlap

Suppose items have two separate identity keys. With A = (x, a),
B = (x, b) and C = (y, b) in one apply, the replica sees both matches at
once. It emits aliases joining A to B on x and B to C on b.

Now apply B and C first, then A, keeping A's writes oldest. If C wrote
last, the merged row shows (y, b). The group has relinquished x, so A
stays separate. If B wrote last, the row still shows (x, b) and A joins.
The [SQLite test](../crates/sqlite/tests/regressions.rs) checks both clock
orders and exchanges the aliases. Both replicas then show one row.

An alias is irreversible, even when the matching value changes. A historical
value alone reserves no key. In the split case with two rows, both keys
are populated and disagree. Calling `declare_same` then returns
`Refusal::Identity` and leaves both rows intact. Applications that need
historical identifiers must preserve that evidence separately.

## What to exchange

Keep sending changes the replica produces while applying incoming changes.
A receiver that saw both deletions at once may have no copy of its own. It
learns the title when the write on B reaches it. The [replay laws](recovery.md#what-replay-proves)
apply to the same complete set of changes, including these writes. Different
batch boundaries can produce different sets from the same application edits.

[Transfer rules](../crates/core/src/rehome.rs) compare the previous winning
write with what the survivors already hold. A higher score can win even at an
older clock on a greatest-value field. Fields written together retain their
common clock, including explicit NULLs. Owners and natural key fields stay
on their original members. Several survivors can each need a copy.

## What checks this

- The [two-device test](../crates/sqlite/tests/generated.rs) starts with SQL
  inserts and lets the kernel discover the identity. The [ledger](../crates/sqlite/tests/drawn/ledger/history.rs)
  records group membership at each step and which fields of each write had
  arrived. It chooses values from application acts without requiring a copy
  to appear in that step's outbox. The Rust model supplies membership and
  liveness at these boundaries. One case follows a copy through another
  owner loss on the receiving device. The ledger orders steps by the length
  of the shared log, preserving local order between sends. A peer can only
  receive a new copy after its sender has appended it.
- The [three-member test](../crates/sqlite/tests/regressions/transfers.rs)
  starts with known aliases. It tries the 24 orders and eight batch partitions
  per order of shelf loss, source deletion, a competing title and deletion of
  the competitor. A separate calculation predicts the exact outgoing changes
  and visible row after each batch. It checks duplicate delivery, a late
  receiver and replay after deleting the last survivor.

## Collecting pending deletions in steps

A request to collect one row can [include later rows](../crates/sqlite/src/replica.rs)
when they decide which members survive. Suppose three members have different
owners. The first holds the winning title, the second the highest score and
the third the owner the row shows. Delete the first two owners before
collecting. Copying the title to the second member would waste a write.

The [bounded collection test](../crates/sqlite/tests/generated.rs) tries all
six orders of those deletions and an unrelated deletion. In each, the two
related deletions commit together and only the third member receives copies.
In two controls just one related owner disappears. Both survivors receive a
copy while the unrelated deletion still waits. The test checks the outbox
after each step and checks the ledger's predictions using only the ends
of the loop. It compares all changes and clocks with a whole collect,
allowing for a difference in outbox order. In the controls a whole collect
can queue both deletions before the copies. With one-row steps the copies
precede the unrelated deletion.

Eight more cases edit the visible title just before or just after deleting
one hidden owner. An unrelated deletion comes first or last. The edit and
the related deletion commit together in both orders. The edit reaches all
three members live at the start, sharing one fresh clock. If the first
owner disappears, the old title needs no copy. If the second disappears,
both survivors receive the highest score at its original clock.

The [ledger](../crates/sqlite/tests/drawn/ledger.rs) checks the bundle it
attributes to the edit. If that bundle reaches a member that lost its
owner during collection, a surviving peer from the original live group
must receive the same field, value and clock. A later edit can reach only
the survivors here. The test adds a send to the dead member at that later
clock and checks that the ledger rejects it.

Two clocks on one field can be legitimate. Suppose the application sets
the score to 7 and deletes the owner of the maximum, 9. All three members
receive 7 at the edit clock. Both survivors also receive 9 at its original
clock. The [regression test](../crates/sqlite/tests/generated.rs) accepts
this history and rejects changes to the copied clock or value. It also
rejects a title edit split across two clocks.

The ledger checks which local acts can account for a send of an edited
field. A clock counts only in the collection and merged group of the act
that used it. The test keeps both legitimate copies of 9 and adds a third
send at the clock of the owner's deletion or the creation of an unrelated
record in the same collection as the score. The ledger rejects both.

If no local act in the group used the clock, another member must have
supplied the same field, value and clock in prior changes or the incoming
batch. New sends cannot vouch for one another. This check establishes a
possible source. It does not decide whether a copy was due or detect all
extras at a clock used within the same group. The directed tests also
compare entire outboxes.

The ledger also checks for missing copies of an edited maximum on a local
collect with a deletion and no incoming batch. It reconstructs the live
group from prior changes and local acts, excluding the transfers under
test. When one member loses its owner and the rest of the group stays
together, its old maximum must reach every survivor at the original clock
if it still beats every survivor's register. If even one survivor already
holds that write, or the new edit wins, no transfer is required. The test
removes either copy and then both from the ledger input. This check covers
plain maximum fields outside together sets that can move between members.

These are bounded implementation checks. The Lean laws do not prove which
transfers the adapter generates. The ledger still observes a collect loop
as one step. These cases leave the database alone between calls and take
no incoming changes during the loop.

Run from the workspace root.

```sh
cargo test --locked -p fongo-sync-sqlite --test generated the_ledger_distinguishes
cargo test --locked -p fongo-sync-sqlite --test generated replacing_a_natural_row
cargo test --locked -p fongo-sync-sqlite --test generated bounded_owner_losses
cargo test --locked -p fongo-sync-sqlite --test regressions transferred_writes_across
```
