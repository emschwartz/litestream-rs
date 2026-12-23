//! The rotating seed set: runs seeds from a base until the time is up.
//!
//! `just sim-soak <seconds>` sets `LSR_SIM_BASE_SEED` (default: `date +%s`)
//! and `LSR_SIM_SECONDS`. `just sim-nightly` sets `LSR_SIM_DAY` instead: the
//! nightly workflow's seeds follow from the UTC date ([`lsr_sim::nightly_base`]),
//! so each night runs seeds no other night does and any night is rerun from
//! its date. Every seed's replay line is printed before the run, so a hang or
//! a crash of the process still names its seed, and every failure is printed
//! again at the end with its replay line. The time is checked between seeds; a seed still
//! running when half the time again has passed fails the soak by name (`OVERRAN`), before the
//! CI job's own timeout would cancel it with nothing said (docs/decisions/D371.md). A failing
//! seed belongs in the fixed set once the bug is fixed, as its list of operations: replayed by
//! seed, it would stop reproducing the bug the next time the generator changes.
//!
//! The soak is also accountable for what it reached: every passing seed's
//! reach is summed, written as JSON to `LSR_SIM_REACH_OUT` when it is set
//! (the nightly workflow uploads it), and judged by [`lsr_sim::marks::gate`].
//! A fault class's required count that no seed reached fails the soak as a
//! failing seed does. The marks too rare for the nightly's seeds to reach reliably
//! come from `lsr_sim::scenario::coverage`, run once ahead of the seeds; a scenario that stops
//! reaching its mark fails the soak too.
//!
//! `long_seeds` is the same soak at the large profile (`docs/decisions/D277.md`): long
//! histories, larger transactions, the nightly's laws, seeds from the upper half of the night's
//! range, and `LSR_SIM_SHARD=i/n` so n jobs run disjoint seeds. It is not gated: a shard runs
//! tens of seeds, too few to reach every row, and the rotating set already gates the rows. Its
//! reach is written beside the others' so the shards can be summed by hand. Its restore checks
//! are thinned once a seed's restores have applied the profile's budget of files
//! (`docs/decisions/D697.md`); each seed's line and the last line say how many were.

use std::time::{Duration, Instant};

use lsr_sim::scenario::coverage;
use lsr_sim::{
    FRESH_SEEDS_MAX, Failure, Reach, RunReport, Seed, Shard, Weights, fresh_base, long_base,
    nightly_base, run,
};

const STEPS: u32 = 300;

/// The large profile's step count (`docs/decisions/D277.md`).
const LONG_STEPS: u32 = 5_000;

/// The mix the rotating soak runs a seed under: at most two causes of failure a run
/// (`docs/decisions/D754.md`).
fn mix(seed: Seed) -> Weights {
    Weights::capped(seed).with_nightly_laws(seed)
}

/// The mix the long set runs a seed under.
fn long_mix(seed: Seed) -> Weights {
    mix(seed).with_large_sizes()
}

/// The replay line of a rotating soak run, derived from the mix it ran.
fn replay(seed: Seed, steps: u32) -> String {
    mix(seed).replay_line(seed, Some(steps))
}

/// A rotating seed's failure, with the line that replays it under the mix it ran.
fn told(failure: &Failure) -> String {
    failure.told(&replay(failure.seed, failure.steps))
}

/// The commit under test (`LSR_SIM_COMMIT`): a seed replays only at its commit.
fn commit() -> String {
    std::env::var("LSR_SIM_COMMIT").unwrap_or_default()
}

/// The seeds a soak ran: where it started, the last it ran, the step between them (a shard's
/// seed count) and how many ran.
struct Span {
    first: Seed,
    last: Option<Seed>,
    stride: u64,
    ran: u64,
}

impl Span {
    /// The soak's record line (docs: simulation-testing skill, the record line): the commit and the
    /// generator's tree (`LSR_SIM_TREE`, the whole sim crate's hash), the mix, the seeds and steps.
    fn line(&self, mix: &str, steps: u32) -> String {
        format!(
            "soak @{} (sim tree {}), {} seeds x {steps} steps, mix: {mix}, seeds 0x{} to {} stride {}",
            commit(),
            std::env::var("LSR_SIM_TREE").unwrap_or_default(),
            self.ran,
            self.first,
            self.last
                .map_or_else(|| "none".to_owned(), |seed| format!("0x{seed}")),
            self.stride,
        )
    }

    /// Prints the record line and appends it to the job summary when CI gives one.
    fn announce(&self, mix: &str, steps: u32, gate: Option<&lsr_sim::marks::Gate>) {
        use std::io::Write;
        let line = self.line(mix, steps);
        let verdict = gate.map_or(String::new(), |gate| {
            format!(
                ", marks gate {}",
                if gate.passed() { "passed" } else { "FAILED" }
            )
        });
        println!("{line}{verdict}");
        if let Ok(path) = std::env::var("GITHUB_STEP_SUMMARY")
            && let Ok(mut summary) = std::fs::OpenOptions::new().append(true).open(path)
        {
            writeln!(summary, "{line}{verdict}\n").expect("the job summary is writable");
        }
    }
}

/// Runs `seed` on a thread of its own and waits for it until `deadline`. `None` when it is
/// still running then: the soak names the seed and fails, instead of running on until the CI
/// job's own timeout cancels it with no word of which seed or why (docs/decisions/D371.md).
#[expect(
    clippy::disallowed_methods,
    reason = "the soak's deadline is wall-clock; each run uses simulated time"
)]
fn watched(
    seed: Seed,
    steps: u32,
    weights: Weights,
    deadline: Instant,
) -> Option<Result<RunReport, Failure>> {
    let (done, outcome) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        // The receiver is gone only once the soak has given up on this seed: nothing to tell.
        if done.send(run(seed, steps, &weights)).is_err() {}
    });
    match outcome.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        Ok(outcome) => Some(outcome),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => None,
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            panic!("seed 0x{seed} panicked: {}", replay(seed, steps))
        }
    }
}

/// How long past its budget a soak waits for the seed under way: half the budget again. CI's
/// jobs leave more than that before their own timeout (the 1200 s long shard in a 40-minute job,
/// the 900 s nightly in a 45-minute one), so a seed that overruns fails here, by name.
fn deadline(until: Instant, seconds: u64) -> Instant {
    until
        .checked_add(Duration::from_secs(seconds / 2))
        .unwrap_or(until)
}

/// The mix of the rotating set, as the record line and the reach file name it.
const MIX: &str = "capped + nightly laws";

/// The mix of the large profile.
const LONG_MIX: &str = "capped + nightly laws + large sizes";

/// The base seed: `LSR_SIM_DAY` (a UTC date, `YYYYMMDD`) names a night's
/// range, else `LSR_SIM_BASE_SEED` is the seed itself.
fn base() -> u64 {
    match std::env::var("LSR_SIM_DAY") {
        Ok(day) => nightly_base(&day).expect("LSR_SIM_DAY is a date, YYYYMMDD"),
        Err(_) => std::env::var("LSR_SIM_BASE_SEED")
            .expect("LSR_SIM_BASE_SEED or LSR_SIM_DAY")
            .parse()
            .expect("LSR_SIM_BASE_SEED is a number"),
    }
}

#[test]
#[ignore = "runs for LSR_SIM_SECONDS; use `just sim-soak` or `just sim-nightly`"]
#[expect(
    clippy::disallowed_methods,
    reason = "the soak runs for a wall-clock budget; each run uses simulated time"
)]
fn rotating_seeds() {
    let base = base();
    let seconds: u64 = std::env::var("LSR_SIM_SECONDS")
        .expect("LSR_SIM_SECONDS")
        .parse()
        .expect("LSR_SIM_SECONDS is a number");
    let until = Instant::now() + Duration::from_secs(seconds);
    let mut failed = Vec::new();
    let mut span = Span {
        first: Seed::new(base),
        last: None,
        stride: 1,
        ran: 0,
    };
    let mut reach = Reach::default();
    println!("{}", span.line(MIX, STEPS));
    // The marks a thousand random seeds do not reliably reach, from short explicit histories.
    let mut unreached = Vec::new();
    for scenario in coverage() {
        match scenario.run() {
            Ok(reached) => reach.merge(&reached),
            Err(why) => {
                println!("{why}");
                unreached.push(why);
            }
        }
    }
    let mut overran = None;
    for n in base.. {
        if Instant::now() >= until {
            break;
        }
        let seed = Seed::new(n);
        println!("{}", replay(seed, STEPS));
        let weights = mix(seed);
        let Some(outcome) = watched(seed, STEPS, weights, deadline(until, seconds)) else {
            println!(
                "OVERRAN: seed 0x{seed} is still running past the soak's budget and half again"
            );
            overran = Some(seed);
            break;
        };
        if let Ok(report) = &outcome {
            reach.merge(&report.reach);
        }
        if let Err(failure) = outcome {
            println!("{}", told(&failure));
            failed.push(failure);
        }
        span.last = Some(seed);
        span.ran += 1;
    }
    println!(
        "ran {} seeds from {base}, {} failed",
        span.ran,
        failed.len()
    );
    // Last, so the failures are the end of a log that named every seed.
    for failure in &failed {
        println!("FAILED @{} {}", commit(), told(failure));
    }
    let commands: Vec<String> = failed
        .iter()
        .map(|failure| replay(failure.seed, failure.steps))
        .chain(overran.map(|seed| replay(seed, STEPS)))
        .collect();
    write_failed(&commands);
    let lines: Vec<String> = failed
        .iter()
        .map(|failure| replay(failure.seed, failure.steps))
        .chain(overran.map(|seed| format!("{} (overran the budget)", replay(seed, STEPS))))
        .collect();
    let gate = lsr_sim::marks::gate(&reach);
    println!("gate zeros: {:?}", gate.zeros);
    println!("gate stale exemptions: {:?}", gate.stale);
    println!("gate undrawn classes drawn: {:?}", gate.drawn_undrawn);
    span.announce(MIX, STEPS, Some(&gate));
    write_reach("live", MIX, STEPS, &span, &reach, Some(&gate));
    assert!(lines.is_empty(), "failing seeds:\n{}", lines.join("\n"));
    assert!(
        unreached.is_empty(),
        "coverage scenarios that no longer reach their marks:\n{}",
        unreached.join("\n")
    );
    assert!(
        gate.passed(),
        "the soak left required marks unreached: {gate:?}"
    );
}

fn replay_long(seed: Seed) -> String {
    long_mix(seed).replay_line(seed, Some(LONG_STEPS))
}

/// The base of a long run: `LSR_SIM_DAY` names the upper half of a night's range, else
/// `LSR_SIM_BASE_SEED` is the first seed itself.
fn long_start() -> u64 {
    match std::env::var("LSR_SIM_DAY") {
        Ok(day) => long_base(&day).expect("LSR_SIM_DAY is a date, YYYYMMDD"),
        Err(_) => base(),
    }
}

/// How many checks the restore budget thinned, of how many, when it thinned any
/// (docs/decisions/D697.md): coverage a long run gave up, so its line says so.
fn thinned(reach: &Reach) -> String {
    let (thinned, full) = (reach.get("check.thinned"), reach.get("check.runs"));
    if thinned == 0 {
        return String::new();
    }
    format!(
        ", {thinned} of {} restore checks thinned",
        thinned.saturating_add(full)
    )
}

#[test]
#[ignore = "runs for LSR_SIM_SECONDS; use `just sim-long`"]
#[expect(
    clippy::disallowed_methods,
    reason = "the soak runs for a wall-clock budget; each run uses simulated time"
)]
fn long_seeds() {
    let base = long_start();
    let shard = Shard::parse(&std::env::var("LSR_SIM_SHARD").unwrap_or_else(|_| "0/1".to_owned()))
        .expect("LSR_SIM_SHARD is INDEX/COUNT");
    let seconds: u64 = std::env::var("LSR_SIM_SECONDS")
        .expect("LSR_SIM_SECONDS")
        .parse()
        .expect("LSR_SIM_SECONDS is a number");
    let until = Instant::now() + Duration::from_secs(seconds);
    let mut failed = Vec::new();
    let mut span = Span {
        first: shard.seeds(base).next().unwrap_or_else(|| Seed::new(base)),
        last: None,
        stride: shard.count(),
        ran: 0,
    };
    let mut reach = Reach::default();
    println!("{}", span.line(LONG_MIX, LONG_STEPS));
    let mut overran = None;
    for seed in shard.seeds(base) {
        if Instant::now() >= until {
            break;
        }
        println!("{}", replay_long(seed));
        let started = Instant::now();
        let weights = long_mix(seed);
        let Some(outcome) = watched(seed, LONG_STEPS, weights, deadline(until, seconds)) else {
            println!(
                "OVERRAN: seed 0x{seed} is still running after {:.1} s, past the soak's budget and half again",
                started.elapsed().as_secs_f64()
            );
            overran = Some(seed);
            break;
        };
        let mut checks = String::new();
        match outcome {
            Ok(report) => {
                checks = thinned(&report.reach);
                reach.merge(&report.reach);
            }
            Err(failure) => {
                println!("{}", failure.told(&replay_long(failure.seed)));
                failed.push(failure);
            }
        }
        println!("took {:.1} s{checks}", started.elapsed().as_secs_f64());
        span.last = Some(seed);
        span.ran += 1;
    }
    println!(
        "ran {} seeds of {shard:?} from {base}, {} failed{}",
        span.ran,
        failed.len(),
        thinned(&reach)
    );
    for failure in &failed {
        let told = failure.told(&replay_long(failure.seed));
        println!("FAILED @{} {told}", commit());
    }
    let commands: Vec<String> = failed
        .iter()
        .map(|failure| replay_long(failure.seed))
        .chain(overran.map(replay_long))
        .collect();
    write_failed(&commands);
    let lines: Vec<String> = failed
        .iter()
        .map(|failure| replay_long(failure.seed))
        .chain(overran.map(|seed| format!("{} (overran the budget)", replay_long(seed))))
        .collect();
    span.announce(LONG_MIX, LONG_STEPS, None);
    write_reach("live-large", LONG_MIX, LONG_STEPS, &span, &reach, None);
    assert!(lines.is_empty(), "failing seeds:\n{}", lines.join("\n"));
}

/// A pull request's fresh set (`docs/decisions/D408.md`): `LSR_SIM_SEEDS` seeds of the nightly's mix
/// from the head commit's hash (`LSR_SIM_SHA`), so every push runs seeds no other push and no
/// night has run. A count, not a time: the same push always runs the same seeds, and a runner
/// too slow to finish them within `LSR_SIM_SECONDS` fails the job by name instead of passing on
/// fewer. Not gated on reach (a thousand seeds do not promise every row) and no coverage
/// scenarios: the nightly does both.
#[test]
#[ignore = "runs LSR_SIM_SEEDS seeds; use `just sim-pr`"]
#[expect(
    clippy::disallowed_methods,
    reason = "the budget is wall-clock; each run uses simulated time"
)]
fn fresh_seeds() {
    let sha = std::env::var("LSR_SIM_SHA").expect("LSR_SIM_SHA");
    let base = fresh_base(&sha).expect("LSR_SIM_SHA is a commit hash");
    let count: u64 = std::env::var("LSR_SIM_SEEDS")
        .expect("LSR_SIM_SEEDS")
        .parse()
        .expect("LSR_SIM_SEEDS is a number");
    assert!(
        (1..=FRESH_SEEDS_MAX).contains(&count),
        "LSR_SIM_SEEDS is 1 to {FRESH_SEEDS_MAX}"
    );
    let seconds: u64 = std::env::var("LSR_SIM_SECONDS")
        .expect("LSR_SIM_SECONDS")
        .parse()
        .expect("LSR_SIM_SECONDS is a number");
    let until = Instant::now() + Duration::from_secs(seconds);
    let mut span = Span {
        first: Seed::new(base),
        last: None,
        stride: 1,
        ran: 0,
    };
    println!("{} (head {sha})", span.line(MIX, STEPS));
    let mut failed = Vec::new();
    let mut unfinished = None;
    for n in base..base.saturating_add(count) {
        let seed = Seed::new(n);
        println!("{}", replay(seed, STEPS));
        // The seed in flight may run half the budget again past it, as in the soaks.
        let Some(outcome) = watched(seed, STEPS, mix(seed), deadline(until, seconds)) else {
            println!("OVERRAN: seed 0x{seed} is still running past the budget and half again");
            unfinished = Some(seed);
            break;
        };
        if let Err(failure) = outcome {
            println!("{}", told(&failure));
            failed.push(failure);
        }
        span.last = Some(seed);
        span.ran += 1;
        if Instant::now() >= until {
            break;
        }
    }
    println!(
        "ran {} of {count} seeds from {base}, {} failed",
        span.ran,
        failed.len()
    );
    for failure in &failed {
        println!("FAILED @{} {}", commit(), told(failure));
    }
    span.announce(MIX, STEPS, None);
    let commands: Vec<String> = failed
        .iter()
        .map(|failure| replay(failure.seed, failure.steps))
        .chain(unfinished.map(|seed| replay(seed, STEPS)))
        .collect();
    write_failed(&commands);
    assert!(
        commands.is_empty(),
        "failing seeds:\n{}",
        commands.join("\n")
    );
    assert_eq!(
        span.ran, count,
        "only {} of {count} seeds ran in {seconds} s: the runner is too slow for the set, not a pass",
        span.ran
    );
}

/// Writes the commands that replay each failing seed, one a line, where `LSR_SIM_FAILED_OUT` names:
/// the nightly's classify job runs them again on the previous night's commit
/// (`docs/decisions/D408.md`). No file when nothing failed, so its presence is the signal.
fn write_failed(commands: &[String]) {
    let Ok(path) = std::env::var("LSR_SIM_FAILED_OUT") else {
        return;
    };
    if !commands.is_empty() {
        std::fs::write(&path, commands.join("\n") + "\n").expect("LSR_SIM_FAILED_OUT is writable");
    }
}

/// Writes the summed reach where `LSR_SIM_REACH_OUT` names: the commit
/// (`LSR_SIM_COMMIT`), the sim crate's tree hash (`LSR_SIM_TREE`), the mix, the seeds run and
/// every key, so nights can be compared: two nights sample one distribution only when the tree
/// hash and the mix match. With the gate's verdict when the soak has one.
fn write_reach(
    profile: &str,
    mix: &str,
    steps: u32,
    span: &Span,
    reach: &Reach,
    gate: Option<&lsr_sim::marks::Gate>,
) {
    let Ok(path) = std::env::var("LSR_SIM_REACH_OUT") else {
        return;
    };
    let keys: serde_json::Map<String, serde_json::Value> = reach
        .listing()
        .into_iter()
        .chain(
            lsr_sim::marks::required_keys()
                .into_iter()
                .map(|key| (key, 0)),
        )
        .map(|(key, n)| (key.clone(), reach.get(&key).max(n).into()))
        .collect();
    let out = serde_json::json!({
        "commit": commit(),
        "sim_tree": std::env::var("LSR_SIM_TREE").unwrap_or_default(),
        "profile": profile,
        "mix": mix,
        "steps": steps,
        "first_seed": format!("0x{}", span.first),
        "last_seed": span.last.map(|seed| format!("0x{seed}")),
        "stride": span.stride,
        "shard": std::env::var("LSR_SIM_SHARD").unwrap_or_default(),
        "seeds_run": span.ran,
        "depth": {
            "required": lsr_sim::marks::DEPTH_KEYS,
            "min_runs": lsr_sim::marks::DEPTH_MIN_RUNS,
        },
        "gate": gate.map(|gate| serde_json::json!({
            "passed": gate.passed(),
            "zeros": gate.zeros,
            "stale_exemptions": gate.stale,
            "undrawn_drawn": gate.drawn_undrawn,
        })),
        "reach": keys,
    });
    let text = serde_json::to_string_pretty(&out).expect("the reach serializes");
    std::fs::write(&path, text).expect("LSR_SIM_REACH_OUT is writable");
    println!("reach written to {path}");
}
