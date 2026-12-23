//! The pacer on tokio's paused clock: every wait below is exact.

use std::time::Duration;

use fongo_sync_app::Pacer;
use fongo_sync_client::Pace;
use tokio::time::{Instant, advance, sleep};

const MS: Duration = Duration::from_millis(1);

fn pacer() -> Pacer {
    Pacer::new(250 * MS, 150 * MS)
}

/// A transaction that holds the lock for `held`.
async fn write(pacer: &Pacer, held: Duration) {
    pacer.ready().await;
    let hold = pacer.begin();
    advance(held).await;
    hold.end();
}

/// How long [`Pacer::ready`] waits.
async fn waits(pacer: &Pacer) -> Duration {
    let start = Instant::now();
    pacer.ready().await;
    start.elapsed()
}

#[tokio::test(start_paused = true)]
async fn writers_leave_the_lock_free_for_the_pause_once_they_have_held_it_for_the_hold() {
    let pacer = pacer();
    assert_eq!(waits(&pacer).await, Duration::ZERO);
    write(&pacer, 100 * MS).await;
    write(&pacer, 100 * MS).await;
    assert_eq!(waits(&pacer).await, Duration::ZERO);
    write(&pacer, 100 * MS).await;
    assert_eq!(waits(&pacer).await, 150 * MS);
    // The pause starts the count again.
    write(&pacer, 200 * MS).await;
    assert_eq!(waits(&pacer).await, Duration::ZERO);
}

/// The pause is counted from the end of the last transaction, so time already spent elsewhere
/// since then counts towards it.
#[tokio::test(start_paused = true)]
async fn the_pause_runs_from_the_end_of_the_last_transaction() {
    let pacer = pacer();
    write(&pacer, 300 * MS).await;
    sleep(100 * MS).await;
    assert_eq!(waits(&pacer).await, 50 * MS);
}

#[tokio::test(start_paused = true)]
async fn a_gap_as_long_as_the_pause_starts_the_count_again() {
    let pacer = pacer();
    write(&pacer, 200 * MS).await;
    sleep(150 * MS).await;
    write(&pacer, 200 * MS).await;
    assert_eq!(waits(&pacer).await, Duration::ZERO);

    sleep(100 * MS).await;
    write(&pacer, 100 * MS).await;
    assert_eq!(waits(&pacer).await, 150 * MS);
}

#[tokio::test(start_paused = true)]
async fn a_transaction_is_spent_once_it_has_used_what_is_left_of_the_hold() {
    let pacer = pacer();
    write(&pacer, 200 * MS).await;
    let hold = pacer.begin();
    advance(49 * MS).await;
    assert!(!hold.spent());
    advance(MS).await;
    assert!(hold.spent());
}

/// A hold dropped without being ended, as when its transaction failed, is counted all the same.
#[tokio::test(start_paused = true)]
async fn a_hold_dropped_unended_is_counted() {
    let pacer = pacer();
    {
        let _hold = pacer.begin();
        advance(300 * MS).await;
    }
    assert_eq!(waits(&pacer).await, 150 * MS);
}

#[tokio::test(start_paused = true)]
async fn a_sync_starts_from_what_writers_held_and_writers_from_what_a_sync_held() {
    let pacer = pacer();
    write(&pacer, 100 * MS).await;
    let pace = pacer.pace_for_sync(Pace {
        hold: Duration::from_secs(9),
        pause: Duration::from_secs(9),
        apply: 7,
        ..Pace::default()
    });
    assert_eq!(
        (pace.held, pace.hold, pace.pause),
        (100 * MS, 250 * MS, 150 * MS)
    );
    assert_eq!(pace.apply, 7);

    sleep(150 * MS).await;
    assert_eq!(pacer.pace_for_sync(Pace::default()).held, Duration::ZERO);

    pacer.synced(200 * MS);
    let hold = pacer.begin();
    advance(50 * MS).await;
    assert!(hold.spent());
    hold.end();
    assert_eq!(waits(&pacer).await, 150 * MS);
}

#[tokio::test(start_paused = true)]
async fn a_writer_reported_during_a_pause_extends_the_wait() {
    let pacer = pacer();
    write(&pacer, 300 * MS).await;
    let (waited, ()) = tokio::join!(waits(&pacer), async {
        sleep(100 * MS).await;
        pacer.after_another_writer();
    });
    assert_eq!(waited, 250 * MS);
    assert_eq!(waits(&pacer).await, Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_pause_beyond_the_clock_range_can_be_cancelled() {
    let pacer = Pacer::new(MS, Duration::MAX);
    write(&pacer, MS).await;
    assert!(tokio::time::timeout(MS, pacer.ready()).await.is_err());
    pacer.after_another_writer();
    assert!(tokio::time::timeout(MS, pacer.ready()).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_transaction_can_spend_the_last_of_a_large_hold() {
    let pacer = Pacer::new(Duration::MAX, 150 * MS);
    pacer.synced(Duration::MAX - MS);
    let hold = pacer.begin();
    assert!(!hold.spent());
    advance(2 * MS).await;
    assert!(hold.spent());
    hold.end();
    assert_eq!(waits(&pacer).await, 150 * MS);
}

#[tokio::test(start_paused = true)]
async fn after_another_writer_the_next_leaves_the_lock_free_first() {
    let pacer = pacer();
    pacer.after_another_writer();
    assert_eq!(waits(&pacer).await, 150 * MS);
    assert_eq!(waits(&pacer).await, Duration::ZERO);
}

/// A pause asked for after another writer is kept where the count is spent too, and the later
/// of the two ends is waited for.
#[tokio::test(start_paused = true)]
async fn after_another_writer_holds_where_the_count_is_spent() {
    let pacer = pacer();
    write(&pacer, 300 * MS).await;
    sleep(100 * MS).await;
    pacer.after_another_writer();
    assert_eq!(waits(&pacer).await, 150 * MS);
    assert_eq!(waits(&pacer).await, Duration::ZERO);
}

/// What a sync reports it held since it last paused replaces what writers held before it, which
/// the sync was given to start from.
#[tokio::test(start_paused = true)]
async fn a_sync_replaces_what_writers_held() {
    let pacer = pacer();
    write(&pacer, 200 * MS).await;
    pacer.synced(100 * MS);
    assert_eq!(waits(&pacer).await, Duration::ZERO);
    let hold = pacer.begin();
    advance(149 * MS).await;
    assert!(!hold.spent());
    advance(MS).await;
    assert!(hold.spent());
}

#[tokio::test(start_paused = true)]
async fn a_pause_of_zero_never_waits() {
    let pacer = Pacer::new(250 * MS, Duration::ZERO);
    write(&pacer, 400 * MS).await;
    assert_eq!(waits(&pacer).await, Duration::ZERO);
    pacer.after_another_writer();
    assert_eq!(waits(&pacer).await, Duration::ZERO);
    let hold = pacer.begin();
    assert!(!hold.spent());
}

#[test]
fn by_default_the_numbers_are_a_syncs() {
    let pacer = Pacer::default();
    let pace = Pace::default();
    assert_eq!((pacer.hold(), pacer.pause()), (pace.hold, pace.pause));
    assert_eq!((pacer.hold(), pacer.pause()), (250 * MS, 150 * MS));
}
