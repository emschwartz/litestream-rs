//! What one judge catches alone, from the swarm, with nothing written for the bug: seeds from
//! `LSR_SIM_BASE_SEED` (default 1) up to `LSR_SIM_SEEDS` of them (default 3000), each 300 steps
//! under its seed's mix (`Weights::mixed`), with only the judges `LSR_SIM_JUDGES` names
//! (`history`, `oracle` or `both`); with `LSR_SIM_BLOCK_LAW` set, every seed's power losses
//! follow the block crash law instead of half of them; with `LSR_SIM_AFTER_RESTART` set (`redo`,
//! `busy` or `nothing`), every seed's app does that after a restart instead of what its mix drew;
//! with `LSR_SIM_NO_WAL_DAMAGE` set, no seed draws WAL damage; with `LSR_SIM_LYING_SYNC` set,
//! every seed's disk lies about the engine's WAL fsync instead of what its mix drew; with
//! `LSR_SIM_APP_IN_TICK` set to a weight, every seed draws app operations inside a tick at it; with
//! `LSR_SIM_SWARM` set, every seed runs its swarm mix (`Weights::swarm`) instead, and with
//! `LSR_SIM_DEFAULT` set the default mix; with `LSR_SIM_HOLD` set to a rate in a thousand, holds
//! are drawn at least that often (`tests/sim/survival.rs`); with `LSR_SIM_NIGHTLY_LAWS` set, the
//! nightly's settings apply (`Weights::with_nightly_laws`: a low TRUNCATE threshold by the seed's
//! own draw); with
//! `LSR_SIM_REMOTE_S3` set, every seed's replica is the S3 store over its in-memory bucket
//! (`lsr_sim::remote`), with `LSR_SIM_REMOTE_MEM` set none is, and with `LSR_SIM_HTTP_FAULT` set
//! to a weight, every seed draws provider faults on its requests at it.
//! Prints every failing seed and the number of seeds run to
//! the first. The generator, weights and step count are the soak's, fixed here so a count of
//! seeds to first failure compares across trees.
//!
//! The redo-world campaign's budget, fixed after the app's after-restart behaviours were frozen
//! (`Weights::after_restart`, `AfterRestart`) and before their first campaign: seeds 1..=3000
//! of 300 steps for each simulator configuration, and on each tree the crash-cycle rig
//! (`crash_cycles::crash_cycle_campaign`, seeds 0..100 of 12 cycles) and the history rig
//! (`rig::real_power_loss_trials`, seeds 1..=50 of 6 cycles).
//!
//! | tree | simulator configurations |
//! |---|---|
//! | main | as drawn, both judges; redo on every seed and the block law, both judges; busy on every seed and the block law, both judges; every failure listed |
//! | main + the planted bug "the boot anchor accepts any tail in the live generation" | redo and the block law, the history judge alone; the same, the oracle alone; as drawn, the history judge alone; to the first failure |
//! | main without the WAL barrier (a scratch revert) | redo and the block law, the history judge alone; busy and the block law, the history judge alone; redo and the block law, the oracle alone; to the first failure |
//!
//! The retry campaign's budget, fixed after `AfterRestart::Retry` (one draw apiece per replayed
//! commit, verbatim or restamped, from its own stream; drawn last in the swarm as half of the
//! redoing apps) and `Weights::lying_wal_sync` (drawn after it, a quarter of swarm seeds) were
//! frozen, and before their first campaign together: seeds 1..=3000 of 300 steps. (One run of
//! the retry law alone, without a lying disk, went first: the plant below survived it.)
//!
//! | tree | simulator configurations |
//! |---|---|
//! | main | retry, the block law and a lying disk on every seed, both judges; every failure listed |
//! | main + the planted bug "the boot witness anchors on any tail it decodes" (`docs/planted-bugs/witness-anchor-held.patch`) | retry, the block law and a lying disk, the history judge alone; the same, the oracle alone; as drawn, both judges; to the first failure |
//!
//! Results: main failed none of 3000. The plant survived all three configurations (3000 seeds
//! each), and the retry law without a lying disk before them. With the plant, 1 seed in 3000
//! (126, under the history configuration) had the boot witness accept a pending file on the
//! anchor alone; a staging fault four steps later forced a snapshot over it.

use lsr_sim::{AfterRestart, Judges, Opts, Seed, Weights, run_with};

const STEPS: u32 = 300;

/// What the app's after-restart behaviours reached, and how often the history judge let a
/// regression through (by a rewind the engine reported, by the driver's excuse, and excused
/// steps the engine never reported), and how many staged files an undone unlink brought back,
/// summed over the passing runs.
const REACHED: [&str; 11] = [
    "app.redo",
    "app.redo_after_loss",
    "app.redo_past_lost_end",
    "app.retry",
    "app.retry_restamped",
    "app.busy",
    "app.busy_past_end",
    "history.rewound",
    "history.excused",
    "history.excused.unreported",
    "staged.Restored",
];

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map_or(default, |v| v.parse().expect("a number"))
}

/// `seed`'s mix, with the overrides `LSR_SIM_BLOCK_LAW` and `LSR_SIM_AFTER_RESTART` name, and
/// with no WAL damage drawn when `LSR_SIM_NO_WAL_DAMAGE` is set: damage regrows the WAL with
/// other bytes by fiat, so leaving it out shows what the application's own behaviour reaches.
pub fn weights(seed: Seed) -> Weights {
    weights_with(seed, &|name| std::env::var(name))
}

/// Every variable [`weights_with`] reads: a replay's failure line prints those set, so the line
/// rebuilds the mix that ran.
pub const MIX_VARS: [&str; 14] = [
    "LSR_SIM_CAPPED",
    "LSR_SIM_SWARM",
    "LSR_SIM_DEFAULT",
    "LSR_SIM_HOLD",
    "LSR_SIM_BLOCK_LAW",
    "LSR_SIM_NIGHTLY_LAWS",
    "LSR_SIM_LARGE",
    "LSR_SIM_LYING_SYNC",
    "LSR_SIM_APP_IN_TICK",
    "LSR_SIM_REMOTE_S3",
    "LSR_SIM_REMOTE_MEM",
    "LSR_SIM_HTTP_FAULT",
    "LSR_SIM_NO_WAL_DAMAGE",
    "LSR_SIM_AFTER_RESTART",
];

/// [`weights`] reading its settings through `var`, so a test can hand it a replay line's.
pub fn weights_with(
    seed: Seed,
    var: &dyn Fn(&str) -> Result<String, std::env::VarError>,
) -> Weights {
    let mut weights = if var("LSR_SIM_SWARM").is_ok() {
        Weights::swarm(seed)
    } else if var("LSR_SIM_CAPPED").is_ok() {
        Weights::capped(seed)
    } else if var("LSR_SIM_DEFAULT").is_ok() {
        Weights::default()
    } else {
        Weights::mixed(seed)
    };
    if let Ok(hold) = var("LSR_SIM_HOLD") {
        weights.hold = weights
            .hold
            .max(hold.parse().expect("LSR_SIM_HOLD is a rate in 1000"));
    }
    weights.block_crash_law |= var("LSR_SIM_BLOCK_LAW").is_ok();
    if var("LSR_SIM_NIGHTLY_LAWS").is_ok() {
        weights = weights.with_nightly_laws(seed);
    }
    if var("LSR_SIM_LARGE").is_ok() {
        weights = weights.with_large_sizes();
    }
    weights.lying_wal_sync |= var("LSR_SIM_LYING_SYNC").is_ok();
    if let Ok(weight) = var("LSR_SIM_APP_IN_TICK") {
        weights.app_in_tick = weight.parse().expect("LSR_SIM_APP_IN_TICK is a weight");
    }
    weights.remote_s3 |= var("LSR_SIM_REMOTE_S3").is_ok();
    weights.remote_s3 &= var("LSR_SIM_REMOTE_MEM").is_err();
    if let Ok(weight) = var("LSR_SIM_HTTP_FAULT") {
        weights.http_fault = weight.parse().expect("LSR_SIM_HTTP_FAULT is a weight");
    }
    if var("LSR_SIM_NO_WAL_DAMAGE").is_ok() {
        weights.wal_damage = 0;
    }
    match var("LSR_SIM_AFTER_RESTART").as_deref() {
        Err(_) => {}
        Ok("redo") => weights.after_restart = AfterRestart::Redo,
        Ok("retry") => weights.after_restart = AfterRestart::Retry,
        Ok("busy") => weights.after_restart = AfterRestart::Busy,
        Ok("nothing") => weights.after_restart = AfterRestart::Nothing,
        Ok(other) => panic!("LSR_SIM_AFTER_RESTART is redo, retry, busy or nothing, not {other}"),
    }
    weights
}

#[test]
#[ignore = "runs LSR_SIM_SEEDS seeds; set LSR_SIM_JUDGES"]
fn seeds_to_first_failure() {
    let judges = match std::env::var("LSR_SIM_JUDGES").as_deref() {
        Ok("history") => Judges {
            oracle: false,
            history: true,
        },
        Ok("oracle") => Judges {
            oracle: true,
            history: false,
        },
        Ok("both") | Err(_) => Judges::default(),
        Ok(other) => panic!("LSR_SIM_JUDGES is history, oracle or both, not {other}"),
    };
    let (base, seeds) = (env("LSR_SIM_BASE_SEED", 1), env("LSR_SIM_SEEDS", 3000));
    let stop_at_first = std::env::var("LSR_SIM_ALL").is_err();
    let opts = Opts {
        judges,
        ..Opts::default()
    };
    let mut failed = Vec::new();
    let mut reached = [0_u64; REACHED.len()];
    let mut losses = 0_u64;
    for n in base..base.saturating_add(seeds) {
        let seed = Seed::new(n);
        let weights = weights(seed);
        let ran = run_with(seed, STEPS, &weights, &opts);
        if let Ok(report) = &ran {
            for (sum, key) in reached.iter_mut().zip(REACHED) {
                *sum += report.reach.get(key);
            }
            losses += u64::from(report.power_losses);
        }
        if let Err(failure) = ran {
            println!(
                "FAILED after {} seeds: {failure}",
                n.saturating_sub(base).saturating_add(1)
            );
            println!("{}", weights.replay_line(seed, Some(failure.steps)));
            failed.push(n);
            if stop_at_first {
                break;
            }
        }
    }
    let reached: Vec<_> = REACHED.iter().zip(reached).collect();
    println!("passing runs: {losses} power losses; {reached:?}");
    println!(
        "{judges:?}: {} failed of seeds from {base}: {failed:?}",
        failed.len()
    );
}
/// The settings a replay line names, as `just sim-replay` would see them in its environment.
fn env_of(line: &str) -> std::collections::HashMap<String, String> {
    line.split(' ')
        .take_while(|word| *word != "just")
        .map(|word| {
            let (name, value) = word.split_once('=').expect("NAME=value");
            (name.to_owned(), value.to_owned())
        })
        .collect()
}

/// The line printed for a run replays the mix that run had, for every way the sets build one.
#[test]
fn a_replay_line_rebuilds_the_mix_it_was_printed_for() {
    type Build = (&'static str, fn(Seed) -> Weights);
    let builds: [Build; 12] = [
        ("mixed", Weights::mixed),
        ("mixed + laws (the go judge)", |s| {
            Weights::mixed(s).with_nightly_laws(s)
        }),
        ("swarm", Weights::swarm),
        ("swarm + laws", |s| Weights::swarm(s).with_nightly_laws(s)),
        ("swarm + laws + large", |s| {
            Weights::swarm(s).with_nightly_laws(s).with_large_sizes()
        }),
        ("capped + laws (the soak)", |s| {
            Weights::capped(s).with_nightly_laws(s)
        }),
        ("capped + laws + large (the long set)", |s| {
            Weights::capped(s).with_nightly_laws(s).with_large_sizes()
        }),
        ("default", |_| Weights::default()),
        ("default + laws", |s| {
            Weights::default().with_nightly_laws(s)
        }),
        ("mixed + large", |s| Weights::mixed(s).with_large_sizes()),
        ("default + hold (survival)", |_| Weights {
            hold: 40,
            ..Weights::default()
        }),
        ("swarm on s3 with faults (remote_s3)", |s| {
            let mut weights = Weights::swarm(s);
            weights.remote_s3 = true;
            weights.http_fault = 40;
            weights
        }),
    ];
    for n in 1..=40 {
        let seed = Seed::new(n);
        for (name, build) in builds {
            let ran = build(seed);
            let line = ran.replay_line(seed, Some(300));
            let env = env_of(&line);
            let replayed = weights_with(seed, &|name| {
                env.get(name).cloned().ok_or(std::env::VarError::NotPresent)
            });
            assert_eq!(ran, replayed, "{name}, seed {n}: {line}");
        }
    }
}
