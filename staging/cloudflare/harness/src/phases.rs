//! The phases of a scenario: what each asked of the server, printed as it ends and as one table at
//! the end, and what is printed where one fails.

use std::time::{Duration, Instant};

use fongo_sync_http::Origin;

use crate::count::{SharedLog, Tally, locked};
use crate::device::Place;
use crate::{Clock, Failure};

/// The phases so far, each with what it counted.
pub struct Phases {
    log: SharedLog,
    done: Vec<(String, Tally, Duration)>,
}

impl Phases {
    /// Runs one phase and prints what it asked of the server, also where it fails.
    pub async fn run(
        &mut self,
        name: &str,
        work: impl AsyncFnOnce() -> Result<String, Failure>,
    ) -> Result<(), Failure> {
        locked(&self.log).take();
        let begun = Instant::now();
        let result = work().await;
        let took = begun.elapsed();
        let routes = locked(&self.log).take();
        let note = result.as_deref().unwrap_or("FAILED");
        println!("\n{name}: {note} ({:.1} s)", took.as_secs_f64());
        let mut total = Tally::default();
        for (route, tally) in &routes {
            let statuses: Vec<_> = tally
                .statuses
                .iter()
                .map(|(class, n)| format!("{n} x {class}"))
                .collect();
            println!(
                "  {route}: {}; {} bytes up, {} down, {:.2} s",
                statuses.join(", "),
                tally.up,
                tally.down,
                tally.waited.as_secs_f64()
            );
            total.add(tally);
        }
        self.done.push((name.to_owned(), total, took));
        result.map(drop)
    }

    fn table(&self) {
        println!("\n| Phase | Requests | Bytes up | Bytes down | Seconds | of them waiting |");
        println!("|---|---:|---:|---:|---:|---:|");
        let (mut all, mut time) = (Tally::default(), Duration::ZERO);
        let row = |name: &str, tally: &Tally, took: Duration| {
            println!(
                "| {name} | {} | {} | {} | {:.1} | {:.1} |",
                tally.requests,
                tally.up,
                tally.down,
                took.as_secs_f64(),
                tally.waited.as_secs_f64()
            );
        };
        for (name, tally, took) in &self.done {
            row(name, tally, *took);
            all.add(tally);
            time += *took;
        }
        row("all", &all, time);
    }
}

/// Runs a scenario with devices in a directory of its own. Whether all of it was as it should be.
pub async fn run(
    origin: &Origin,
    key: &[u8; 32],
    clock: Clock,
    scenario: impl AsyncFnOnce(&mut Phases, &Place) -> Result<(), Failure>,
) -> Result<bool, Failure> {
    let dir = tempfile::tempdir()?;
    let log = SharedLog::default();
    let place = Place {
        dir: dir.path().to_owned(),
        origin: origin.clone(),
        key: *key,
        clock,
        log: log.clone(),
    };
    let mut phases = Phases {
        log,
        done: Vec::new(),
    };
    let result = scenario(&mut phases, &place).await;
    phases.table();
    dir.close()?;
    let Err(error) = result else {
        println!("\nall phases passed");
        return Ok(true);
    };
    println!("\nFAILED: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        println!("  because: {cause}");
        source = cause.source();
    }
    println!("the last requests, the newest last:");
    for exchange in locked(&phases.log).last() {
        println!("  {exchange}");
    }
    Ok(false)
}
