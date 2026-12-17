//! Compressed maintenance ladders (`lsr_sim::ladder`): a swarm seed runs its compactions,
//! snapshots and retention on a schedule short enough to come due inside the history, and the
//! retention oracle judges against the same windows.

use lsr_sim::ladder::Ladder;
use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, RunReport, Seed, Weights};

/// Three levels at 2, 6 and 18 s, a snapshot every 36 s and kept 36 s, level 0 kept 5 s and
/// checked every second.
fn ladder() -> Ladder {
    Ladder::new(
        vec![2_000, 6_000, 18_000],
        36_000,
        36_000,
        Some(5_000),
        1_000,
    )
    .unwrap_or_else(|| panic!("the ladder is a schedule Maintenance::new accepts"))
}

/// Thirty bursts of a commit and four ticks, with the healthy tail's 400 s after them: some
/// seven minutes in all, with no jump of a day.
fn history() -> Vec<Op> {
    (0..30)
        .flat_map(|_| {
            [
                Op::Commit {
                    pages: 1,
                    grow: false,
                },
                Op::Tick,
                Op::Tick,
                Op::Tick,
                Op::Tick,
            ]
        })
        .collect()
}

fn run(opts: &Opts) -> RunReport {
    match run_ops(Seed::new(1), &history(), opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    }
}

/// On the ladder the history lives compactions to level 3, several retention passes and
/// snapshots, and the retention oracle judges each against the ladder's own windows. Go's
/// defaults delete a fraction as much in the same seven minutes: the ladder is what lives it.
#[test]
fn a_compressed_ladder_lives_its_retention_in_seven_minutes() {
    let lived = run(&Opts {
        ladder: Some(ladder()),
        ..Opts::default()
    });
    let reach = &lived.reach;
    assert!(reach.get("ladder.put.level.3") > 0, "{reach:?}");
    assert!(reach.get("ladder.retention_lived") > 0, "{reach:?}");
    let defaults = run(&Opts::default());
    assert!(
        reach.get("delete.calls") > defaults.reach.get("delete.calls").saturating_mul(2),
        "{:?} against {:?}",
        reach.get("delete.calls"),
        defaults.reach.get("delete.calls"),
    );
}

/// A third of the swarm keeps Go's defaults and the rest draws a ladder, every one of them
/// built by `Maintenance::new`; the draws span one to three levels.
#[test]
fn the_swarm_draws_ladders_in_most_seeds_and_defaults_in_some() {
    let mut ladders = 0_u32;
    let mut sizes = std::collections::BTreeSet::new();
    for n in 1..=300 {
        let weights = Weights::swarm(Seed::new(n));
        if let Some(ladder) = &weights.ladder {
            ladders += 1;
            sizes.insert(ladder.source().matches(',').count());
        }
    }
    assert!((150..=250).contains(&ladders), "{ladders} of 300 seeds");
    assert!(sizes.len() >= 3, "{sizes:?}");
}

/// An idle engine on a ladder that checks level-0 retention every few seconds keeps waking
/// while an aged, covered level-0 file waits for the whole listing that deletes it (up to 15
/// minutes after the last, `docs/decisions/D193.md`). Each wake is one its schedule owes, so the
/// engine is at rest meanwhile (`docs/decisions/D665.md`). The history is a shrunk swarm seed:
/// a torn WAL header and a stripped origin leave the engine with that wait to sit out.
#[test]
fn an_idle_engine_checking_retention_often_settles_by_the_whole_listing() {
    use lsr_sim::OtherProcessMode;
    use lsr_sim::generate::{AppAt, AppOp, MetaOp, WalOp};
    let ops = [
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::ReaderEnd,
        },
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Checkpoint(OtherProcessMode::Passive),
        },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 4,
        },
        Op::StagingDamage(MetaOp::StripNewestOrigin),
    ];
    let ladder = Ladder::new(
        vec![2_866, 8_598, 34_392],
        68_784,
        136_755,
        Some(26_009),
        4_454,
    )
    .unwrap_or_else(|| panic!("the ladder is a schedule Maintenance::new accepts"));
    let opts = Opts {
        drawn: true,
        error_domain: true,
        staging_fs: true,
        latency_tail: true,
        after_restart: lsr_sim::AfterRestart::Busy,
        clock_law: lsr_sim::ClockLaw::EachRead,
        remote_parts: lsr_sim::remote::Parts::new(256, 3),
        ladder: Some(ladder),
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x15), &ops, &opts) {
        panic!("{failure}");
    }
}
