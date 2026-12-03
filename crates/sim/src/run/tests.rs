use super::*;

mod late;

fn ops(trace: &[String]) -> Vec<&str> {
    trace
        .iter()
        .map(String::as_str)
        .filter(|l| {
            l.split(':')
                .next()
                .is_some_and(|n| n.parse::<u32>().is_ok())
        })
        .collect()
}

#[test]
fn a_short_run_passes() {
    let report = run(Seed::new(1), 40, &Weights::default()).unwrap_or_else(|f| panic!("{f}"));
    assert_eq!(report.steps, 40);
    assert!(report.ticks > 0);
}

/// A seed replays: two runs give the same report down to every trace line,
/// event, recorder entry (with the clock it read) and reach count. A
/// `HashMap` on a sim path, a clock or a thread would show here first.
#[test]
fn the_same_seed_gives_the_same_full_report() {
    let opts = Opts {
        trace: true,
        record: true,
        ..Opts::default()
    };
    for n in 1..=8 {
        let seed = Seed::new(n);
        let weights = Weights::mixed(seed);
        let first = run_with(seed, 300, &weights, &opts);
        let second = run_with(seed, 300, &weights, &opts);
        match (first, second) {
            (Ok(a), Ok(b)) => {
                assert!(!a.trace.is_empty() && !a.seen.is_empty() && !a.remote_events.is_empty());
                assert_eq!(a, b, "seed {n}");
            }
            (Err(a), Err(b)) => assert_eq!(a, b, "seed {n}"),
            (a, b) => panic!("seed {n} passed once and failed once: {a:?} {b:?}"),
        }
    }
}

#[test]
fn history_is_prefix_stable() {
    let opts = Opts {
        plant: None,
        trace: true,
        ..Opts::default()
    };
    let short =
        run_with(Seed::new(5), 60, &Weights::default(), &opts).unwrap_or_else(|f| panic!("{f}"));
    let long =
        run_with(Seed::new(5), 120, &Weights::default(), &opts).unwrap_or_else(|f| panic!("{f}"));
    let (short, long) = (ops(&short.trace), ops(&long.trace));
    assert_eq!(short.len(), 60);
    assert_eq!(short.as_slice(), long.get(..60).unwrap_or_default());
}

fn planted(step: u32) -> Opts {
    Opts {
        plant: Some((step, bug_fault("planted"))),
        trace: false,
        ..Opts::default()
    }
}

#[test]
fn failure_prints_replay_line() {
    let failure = run_with(Seed::new(2), 200, &Weights::default(), &planted(117)).unwrap_err();
    assert_eq!(failure.step, 117);
    let text = failure.message(118);
    let mut lines = text.lines();
    assert_eq!(
        lines.next(),
        Some("seed 0x0000000000000002 failed at step 117: bug fault: planted")
    );
    assert_eq!(
        lines.next(),
        Some("replay: just sim-replay 0x0000000000000002 118")
    );
    let told = failure.told("LSR_SIM_LARGE=1 just sim-replay 0x2 118");
    assert_eq!(
        told.lines().nth(1),
        Some("replay: LSR_SIM_LARGE=1 just sim-replay 0x2 118")
    );
}

#[test]
fn idle_resource_property() {
    let report = run(Seed::new(1), 120, &Weights::default()).unwrap_or_else(|f| panic!("{f}"));
    assert!(report.checks > 0);
}

/// A first sync over a replica that already holds files is the engine starting history over
/// with nothing to prove continuity, so it reports a loss; over an empty replica it does not.
#[test]
fn a_first_sync_over_files_reports_a_loss() {
    use lsr_core::SnapshotCause;
    assert!(snapshot_reports_loss(&SnapshotCause::FirstSync, true));
    assert!(!snapshot_reports_loss(&SnapshotCause::FirstSync, false));
    assert!(!snapshot_reports_loss(
        &SnapshotCause::OperatorRequested,
        true
    ));
}

fn staged_key(txid: u64) -> lsr_core::FileKey {
    lsr_core::FileKey::staged(lsr_ltx::Txid::new(txid).unwrap())
}

/// A backlog staged before one of the tail's commits goes up unchanged and says nothing of the
/// commit: its newest transaction stays the one the commit must pass, up on the replica or not.
#[test]
fn a_backlog_staged_before_a_tail_commit_counts_as_before_it() {
    let mut before = tail::Before::new(None, vec![(staged_key(1), 10), (staged_key(2), 20)]);
    let unchanged = |key: &lsr_core::FileKey| {
        if *key == staged_key(1) {
            vec![10, 10]
        } else {
            vec![20]
        }
    };
    assert_eq!(before.newest(unchanged, None), lsr_ltx::Txid::new(2));
    assert_eq!(
        before.newest(|_| Vec::new(), lsr_ltx::Txid::new(2)),
        lsr_ltx::Txid::new(2)
    );
}

/// A staged file the engine could not trust is written again under its name with the commit in
/// it: once staging or the bucket holds other bytes there, it no longer counts as before the
/// commit, and does not again once its name holds nothing.
#[test]
fn a_staged_file_written_again_after_a_tail_commit_counts_as_after_it() {
    let one = lsr_ltx::Txid::new(1);
    let mut before = tail::Before::new(one, vec![(staged_key(2), 20)]);
    assert_eq!(before.newest(|_| vec![20], None), lsr_ltx::Txid::new(2));
    assert_eq!(before.newest(|_| vec![20, 35], None), one);
    assert_eq!(before.newest(|_| vec![20], None), one);
    assert_eq!(before.newest(|_| Vec::new(), None), one);
}

/// After a step back of 36 s, engine time leads the wall by half the step as the wall passes the
/// reading from before the step, and rejoins it only a full step later: the judge's allowance
/// for the lead must outlast the first moment.
#[test]
fn the_slew_allowance_outlasts_the_wall_passing_the_pre_step_reading() {
    let at = Timestamp::from_unix_millis;
    let (held, slack) = (at(1_000_000), 18_000);
    assert!(
        !slew_over(held, slack, at(1_000_001)),
        "engine time leads still"
    );
    assert!(
        !slew_over(held, slack, at(1_036_000)),
        "until the wall has run a step on"
    );
    assert!(slew_over(held, slack, at(1_036_001)), "and not after");
}

/// Two set-backs of 30 s add up: engine time leads by half of both once the wall is back where it
/// was, so a full retry wait may look 30 s longer, and not one millisecond more.
#[test]
fn two_clock_set_backs_add_up_in_the_retry_allowance() {
    let at = Timestamp::from_unix_millis;
    let held = at(1_000_000);
    let once = slew_after(None, held, 30_000);
    let (_, slack) = slew_after(Some(once), held, 30_000);
    assert_eq!((once.1, slack), (15_000, 30_000));
    let cap = i64::try_from(MAX_BACKOFF.as_millis()).unwrap();
    let waits = |millis: i64| Event::Retrying {
        fault: Fault::StoreTransient,
        until: at(held.unix_millis() + cap + millis),
    };
    assert!(capped(&waits(30_000), held, slack).is_ok());
    assert!(capped(&waits(30_001), held, slack).is_err());
    // Half of the 10 s the wall ran on between the two set-backs closed part of the first lead.
    assert_eq!(slew_after(Some(once), at(1_010_000), 30_000).1, 25_000);
    // A lead that closed long ago adds nothing.
    assert_eq!(slew_after(Some(once), at(2_000_000), 30_000).1, 15_000);
}
