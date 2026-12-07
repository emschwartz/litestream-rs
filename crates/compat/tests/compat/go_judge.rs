//! Pinned Go as the independent judge of the simulator's replicas (`docs/decisions/D324.md`).
//!
//! The simulator's oracle decodes the replica with the code under test. Here a run's bucket is
//! dumped in Go's file layout at the end of the run and the pinned Go (d642746) restores
//! `Latest` from it; the pages must be the model's for the transaction the contract plans. Which
//! replicas are put to Go is `lsr_sim::go_judge`'s rule. Go never sees an `AsOf` or a `-txid`:
//! its semantics differ from ours there (`docs/differences-from-go.md`).
//!
//! With `LSR_SIM_SECONDS` set (`just sim-go-nightly`) the test runs the night's seeds, from
//! `LSR_SIM_DAY`, until the time is up; without it, a fixed set that every `just compat` runs.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test code: an overflow panic is a test failure, which is what a test wants"
)]

use std::path::Path;
use std::time::{Duration, Instant};

use lsr_compat::{GoRestore, GoVersion, Target, go_binary, restore_with_go, write_config};
use lsr_core::needs::{Resource, need};
use lsr_sim::{
    Failure, GoAnswer, GoJudge, Opts, Reach, Seed, Violation, Weights, nightly_base, replay_line,
};

/// Seeds of the fixed set, from 1: each costs about a second with Go's restore.
const FIXED_SEEDS: u64 = 12;
const STEPS: u32 = 300;

/// Go's restore of the replica under `replica`: `Latest` into a fresh output file.
fn ask_go(binary: &Path, replica: &Path) -> GoAnswer {
    let work = tempfile::tempdir().expect("a work directory");
    let (config, db, out) = (
        work.path().join("restore.yml"),
        work.path().join("from.db"),
        work.path().join("out.db"),
    );
    write_config(&config, &db, replica).expect("the config");
    match restore_with_go(binary, &config, &db, &out, Target::Latest).expect("go runs") {
        GoRestore::Restored => GoAnswer::Restored(std::fs::read(&out).expect("go's output")),
        GoRestore::Refused { detail } => GoAnswer::Refused(detail),
    }
}

/// The judge over the pinned build, or `None` when the runner opted out of Go builds.
fn pinned() -> Option<GoJudge> {
    let binary = need(Resource::GoBuilds, || {
        go_binary(GoVersion::Head).map_err(|e| e.to_string())
    })?;
    Some(GoJudge::new(move |replica| ask_go(&binary, replica)))
}

#[expect(
    clippy::result_large_err,
    reason = "a failure is reported once, at the end of a run"
)]
fn run_seed(seed: Seed, go: &GoJudge) -> Result<lsr_sim::RunReport, Failure> {
    let weights = Weights::mixed(seed).with_nightly_laws(seed);
    let opts = Opts {
        go: Some(go.clone()),
        ..Opts::default()
    };
    lsr_sim::run_with(seed, STEPS, &weights, &opts)
}

/// The seeds to run: the night's until `LSR_SIM_SECONDS` is up, else the fixed set.
#[expect(
    clippy::disallowed_methods,
    reason = "the nightly runs for a wall-clock budget; each run uses simulated time"
)]
fn seeds() -> Box<dyn Iterator<Item = Seed>> {
    let Ok(seconds) = std::env::var("LSR_SIM_SECONDS") else {
        return Box::new((1..=FIXED_SEEDS).map(Seed::new));
    };
    let seconds: u64 = seconds.parse().expect("LSR_SIM_SECONDS is a number");
    let day = std::env::var("LSR_SIM_DAY").expect("LSR_SIM_DAY with LSR_SIM_SECONDS");
    let base = nightly_base(&day).expect("LSR_SIM_DAY is a date, YYYYMMDD");
    let until = Instant::now() + Duration::from_secs(seconds);
    Box::new(
        (base..)
            .take_while(move |_| Instant::now() < until)
            .map(Seed::new),
    )
}

/// The replay line of a seed this test ran. The test runs `Weights::mixed` with the nightly's laws,
/// and replay runs the bare mix unless the environment says otherwise, so the line must say so.
/// Not `LSR_SIM_SWARM`: that would replay another mix than the one that failed.
fn replay(seed: Seed) -> String {
    format!("LSR_SIM_NIGHTLY_LAWS=1 {}", replay_line(seed, Some(STEPS)))
}

/// A seed's failure with the line that replays it under the mix it ran.
fn told(failure: &Failure) -> String {
    failure.told(&replay(failure.seed))
}

/// The replay line carries the laws `run_seed` applies and nothing that would change the mix.
#[test]
fn the_replay_line_names_the_mix_the_seed_ran() {
    let line = replay(Seed::new(0x2a));
    assert_eq!(
        line,
        "LSR_SIM_NIGHTLY_LAWS=1 just sim-replay 0x000000000000002a 300"
    );
}

/// Go restores, to the model's pages, the replica of every seed the contract plans, and the
/// run reaches enough of them for that to mean something.
#[test]
#[ignore = "runs the pinned Go binary; just compat"]
fn go_restores_the_pages_the_model_holds() {
    let Some(go) = pinned() else { return };
    let (mut reach, mut ran, mut failed) = (Reach::default(), 0_u64, Vec::new());
    for seed in seeds() {
        println!("{}", replay(seed));
        match run_seed(seed, &go) {
            Ok(report) => reach.merge(&report.reach),
            Err(failure) => {
                println!("{}", told(&failure));
                failed.push(failure);
            }
        }
        ran += 1;
    }
    let judged = reach.get(lsr_sim::go_judge::JUDGED_MARK);
    println!(
        "ran {ran} seeds, Go judged {judged}, {} failed",
        failed.len()
    );
    for (name, count) in reach.iter().filter(|(name, _)| name.starts_with("go.")) {
        println!("  {name}: {count}");
    }
    for failure in &failed {
        println!("FAILED {}", told(failure));
    }
    assert!(
        failed.is_empty(),
        "Go disagrees with the model: {:?}",
        failed.iter().map(told).collect::<Vec<_>>()
    );
    // The floor: a judge that skips every seed passes vacuously.
    assert!(
        judged * 3 >= ran,
        "Go judged {judged} of {ran} seeds, under a third: the rule that skips replicas is too wide"
    );
}

/// The judge has teeth: the same seed whose replica Go restores correctly fails when every
/// file of the dump has a byte flipped.
#[test]
#[ignore = "runs the pinned Go binary; just compat"]
fn a_damaged_dump_fails_the_judge() {
    let Some(go) = pinned() else { return };
    let seed = (1..=FIXED_SEEDS)
        .map(Seed::new)
        .find(|seed| {
            run_seed(*seed, &go)
                .is_ok_and(|report| report.reach.get(lsr_sim::go_judge::JUDGED_MARK) > 0)
        })
        .expect("a fixed seed that Go judges");
    let inner = go.clone();
    let damaged = GoJudge::new(move |replica| {
        flip_a_byte_in_every_file(replica);
        inner.ask(replica)
    });
    match run_seed(seed, &damaged) {
        Err(Failure {
            violation: Violation::GoDisagrees { .. },
            ..
        }) => {}
        other => panic!("a damaged dump got through Go's restore: {other:?}"),
    }
}

fn flip_a_byte_in_every_file(root: &Path) {
    let mut flipped = 0_u32;
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("a directory") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "ltx") {
                let mut bytes = std::fs::read(&path).expect("a file");
                let middle = bytes.len() / 2;
                bytes[middle] ^= 0xff;
                let mtime = std::fs::metadata(&path)
                    .and_then(|m| m.modified())
                    .expect("an mtime");
                std::fs::write(&path, bytes).expect("rewrite");
                std::fs::File::options()
                    .write(true)
                    .open(&path)
                    .and_then(|f| f.set_modified(mtime))
                    .expect("keep the mtime");
                flipped += 1;
            }
        }
    }
    assert!(flipped > 0, "the dump held no file to damage");
}
