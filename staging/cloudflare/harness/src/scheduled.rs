//! Three devices that sync when `fongo-sync-app`'s scheduler says so, as an application's do, while
//! edits arrive on each; and what they ask of the server once nothing happens any more.

use std::cell::Cell;
use std::time::{Duration, Instant};

use fongo_sync_app::{Due, IfDue, SchedulePolicy, Scheduler};

use crate::Failure;
use crate::count::locked;
use crate::device::{Device, Place, Writer, ensure, same_rows};
use crate::phases::Phases;

/// Short enough that two minutes hold several syncs of each kind.
const POLICY: SchedulePolicy = SchedulePolicy {
    settle: Duration::from_secs(2),
    max_wait: Duration::from_secs(10),
    interval: Duration::from_secs(15),
    first_backoff: Duration::from_secs(2),
    max_backoff: Duration::from_secs(30),
};
const EDITS_FOR: Duration = Duration::from_secs(120);
const IDLE_FOR: Duration = Duration::from_secs(60);
/// How often each device asks its scheduler, which asks nothing of the server.
const ASK_EVERY: Duration = Duration::from_millis(250);
/// The longest time from one edit to the next on a device, and the shortest.
const BETWEEN_MS: u64 = 10_000;
const LEAST_MS: u64 = 500;
/// A device hears of an edit within its own interval of the other's sending it.
const CONVERGED_WITHIN: Duration = Duration::from_secs(60);

/// A device and its scheduler, with the syncs that it ran since they were last counted.
struct Scheduled<'a> {
    device: &'a Device,
    scheduler: Scheduler,
    ran: Cell<u64>,
}

impl<'a> Scheduled<'a> {
    async fn new(device: &'a Device, policy: SchedulePolicy) -> Result<Scheduled<'a>, Failure> {
        let library = device.credentials().await?.library_id();
        Ok(Scheduled {
            device,
            scheduler: Scheduler::new(&device.dir, library, "1").with_policy(policy),
            ran: Cell::new(0),
        })
    }

    /// Asks the scheduler until `done`. A sync that fails is printed, and is the scheduler's to
    /// try again.
    async fn follow(&self, done: &Cell<bool>) -> Result<(), Failure> {
        let device = self.device;
        while !done.get() {
            let (scheduler, now) = (&self.scheduler, || device.now());
            let asked = device
                .library
                .sync_stored_if_due(scheduler, &device.server, &device.identity, now, &mut ())
                .await;
            match asked {
                Ok(IfDue::Ran(_)) => self.ran.set(self.ran.get() + 1),
                Ok(IfDue::NotDue { why, .. }) if why != Due::Stopped => {}
                Ok(other) => return Err(format!("{}: {other:?}", device.name).into()),
                Err(error) => println!("{}: a sync failed: {error}", device.name),
            }
            tokio::time::sleep(ASK_EVERY).await;
        }
        Ok(())
    }
}

/// Lets the three follow their schedulers until `work` is done, and gives the syncs they ran.
async fn while_scheduled(
    [a, b, c]: &[Scheduled<'_>; 3],
    work: impl Future<Output = Result<(), Failure>>,
) -> Result<u64, Failure> {
    let done = Cell::new(false);
    let work = async {
        work.await?;
        done.set(true);
        Ok(())
    };
    tokio::try_join!(a.follow(&done), b.follow(&done), c.follow(&done), work)?;
    Ok([a, b, c].iter().map(|s| s.ran.take()).sum())
}

/// Edits now and then, and gives how many edits it made.
async fn edit(device: &Device, seed: u64) -> Result<u64, Failure> {
    let mut writer = Writer::new(seed);
    let begun = Instant::now();
    loop {
        let wait = LEAST_MS + writer.numbers.next() % (BETWEEN_MS - LEAST_MS);
        tokio::time::sleep(Duration::from_millis(wait)).await;
        if begun.elapsed() >= EDITS_FOR {
            return Ok(writer.edits);
        }
        writer.edit(device).await?;
    }
}

pub async fn scenario(phases: &mut Phases, place: &Place) -> Result<(), Failure> {
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    let c = Device::open("C", place).await?;
    let requests = || locked(&place.log).total().requests;

    phases
        .run("A creates the library, B and C join", async || {
            let library = a.create().await?;
            b.join(&a).await?;
            c.join(&a).await?;
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;

    let all = async |policy| -> Result<[Scheduled<'_>; 3], Failure> {
        Ok([
            Scheduled::new(&a, policy).await?,
            Scheduled::new(&b, policy).await?,
            Scheduled::new(&c, policy).await?,
        ])
    };
    let scheduled = all(POLICY).await?;
    phases
        .run("edits arrive on all three for two minutes", async || {
            let edits = Cell::new(0);
            let work = async {
                let made = tokio::try_join!(edit(&a, 21), edit(&b, 22), edit(&c, 23))?;
                edits.set(made.0 + made.1 + made.2);
                Ok(())
            };
            let syncs = while_scheduled(&scheduled, work).await?;
            Ok(format!("{} edits, {syncs} syncs", edits.get()))
        })
        .await?;

    phases
        .run("until all three hold the same rows", async || {
            let begun = Instant::now();
            let work = async {
                loop {
                    let rows = [a.rows().await?, b.rows().await?, c.rows().await?];
                    let same = same_rows(&[&a, &b, &c], &rows);
                    if same.is_ok() || begun.elapsed() > CONVERGED_WITHIN {
                        return same;
                    }
                    tokio::time::sleep(ASK_EVERY).await;
                }
            };
            let syncs = while_scheduled(&scheduled, work).await?;
            let rows = a.rows().await?;
            Ok(format!(
                "{syncs} syncs; {} folders and {} notes on each",
                rows.folders.len(),
                rows.notes.len()
            ))
        })
        .await?;

    // What the last edits still ask for, such as reading back what was sent, is over by now.
    let interval = async || {
        tokio::time::sleep(POLICY.interval).await;
        Ok(())
    };
    phases
        .run("one interval more", async || {
            let syncs = while_scheduled(&scheduled, interval()).await?;
            Ok(format!("{syncs} syncs"))
        })
        .await?;

    let minute = async || {
        tokio::time::sleep(IDLE_FOR).await;
        Ok(())
    };
    phases
        .run("a minute with nothing to do", async || {
            let writes = locked(&place.log).writes();
            let syncs = while_scheduled(&scheduled, minute()).await?;
            ensure!(
                locked(&place.log).writes() == writes && requests() == 2 * syncs,
                "{syncs} syncs with nothing to do made {} requests",
                requests()
            );
            Ok(format!("{syncs} syncs, each 15 s after the last"))
        })
        .await?;

    // Two schedulers of one directory share what they know, so these have to go first.
    drop(scheduled);
    let scheduled = all(SchedulePolicy::default()).await?;
    phases
        .run("a minute by the default policy", async || {
            let syncs = while_scheduled(&scheduled, minute()).await?;
            ensure!(syncs == 3, "{syncs} syncs where each was to open with one");
            Ok(format!("{syncs} syncs, one each as it opened"))
        })
        .await?;
    same_rows(
        &[&a, &b, &c],
        &[a.rows().await?, b.rows().await?, c.rows().await?],
    )
}
