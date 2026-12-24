//! An outside hand deletes the newest staged file after its put landed, and the next start finds
//! the store down. The local course stages a new file under the deleted id. The store answers with
//! faulted reads, the replica's copy reads torn, and the tail judge puts the course's file over it:
//! the case `docs/decisions/D604.md` accepts. Without the outage no course begins, as the listing
//! shows the deleted id (`docs/decisions/D766.md`).

use lsr_core::RestoreTarget;
use lsr_ltx::Txid;
use lsr_sim::generate::{Hold, HttpFault, HttpShape, MetaOp, Op};
use lsr_sim::run::{RunReport, run_ops};
use lsr_sim::{Opts, Seed};

/// Two commits land, an outside hand deletes the newest staged file, the store is down for the next
/// start, and `last` runs. Each file holds both pages of a two-page database, so the course's file
/// is as long as the replica's: the boot's one short read of the replica's then lies too, and the
/// object reads torn on both reads the engine makes of it before it puts the file over it
/// (docs/decisions/D766.md). A shorter object has nothing where the short read looks, and the judge
/// does not excuse a replace after one torn read.
fn ops(last: Op) -> [Op; 9] {
    let commit = || Op::Commit {
        pages: 2,
        grow: false,
    };
    [
        Op::Shrink { pages: 6 },
        Op::UntilPublished,
        commit(),
        Op::Shutdown,
        commit(),
        Op::Shutdown,
        Op::StagingDamage(MetaOp::DeleteNewest),
        OUTAGE,
        last,
    ]
}

const OUTAGE: Op = Op::Hold {
    hold: Hold::StoreDownAll,
    ticks: 40,
};

const LYING: Op = Op::Hold {
    hold: Hold::LyingReads,
    ticks: 60,
};

fn run(last: Op) -> RunReport {
    run_ops(Seed::new(2), &ops(last), &Opts::default())
        .unwrap_or_else(|failure| panic!("{failure}"))
}

/// The key put again under lying reads holds two contents, and the judge excuses exactly that
/// key.
#[test]
fn a_landed_file_deleted_from_staging_and_put_again_under_lying_reads_is_excused() {
    let report = run(LYING);
    assert_eq!(report.reach.get("outside_delete.nothing_in_flight"), 1);
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_delete"),
        1
    );
    assert!(report.reach.get("check.write_once.excused") >= 1);
}

/// [`run`] without the outage: the listing answers, no course begins, and nothing is ever excused.
fn listed(last: Op) -> RunReport {
    let mut ops = ops(last).to_vec();
    ops.retain(|op| *op != OUTAGE);
    let report =
        run_ops(Seed::new(2), &ops, &Opts::default()).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("outside_delete.nothing_in_flight"), 1);
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_delete"),
        0
    );
    assert_eq!(report.reach.get("check.write_once.excused"), 0);
    assert_eq!(report.reach.get("boot.local_course"), 0);
    report
}

/// The same deletion with the replica's reads honest: the start reads the replica's copy whole,
/// never puts the id again, and nothing is excused.
#[test]
fn the_same_deletion_with_honest_reads_uses_no_excuse() {
    listed(Op::Tick);
}

/// The same deletion with the reads lying from the start: the listing shows the deleted id, so no
/// course stages under it, however long the reads lie (docs/decisions/D766.md).
#[test]
fn the_same_deletion_with_the_listing_answering_uses_no_excuse() {
    let report = listed(LYING);
    assert!(
        report.reach.get("hold.LyingReads.engine_reads_flipped") > 0,
        "the engine read nothing while the reads lied"
    );
}

/// The same history with restores polled throughout.
fn polled(seed: u64) -> RunReport {
    let opts = Opts {
        restore_polls: 2,
        ..Opts::default()
    };
    run_ops(Seed::new(seed), &ops(LYING), &opts).unwrap_or_else(|failure| panic!("{failure}"))
}

/// A restore of the latest state (seed 2) or of the key's own id (seed 4) lists the replica
/// before the course's file lands over the key and reads the key after it. It returns the second
/// content, a committed state and what the replica then holds, so it is excused with the
/// overwrite (docs/decisions/D670.md).
#[test]
fn a_restore_across_the_accepted_overwrite_is_judged_with_the_first_content() {
    for seed in [2, 4] {
        let report = polled(seed);
        assert_eq!(
            report.reach.get("judge.torn_replace.outside_staged_delete"),
            1
        );
        assert_eq!(report.reach.get("restore.during.newer_landed"), 1);
    }
}

/// The same race with a restore to an instant before the overwrite. The plan takes the key by the
/// time it listed, and the content read is stamped after the instant. The restore must not answer
/// with it: no excuse covers a commit made after the instant (docs/decisions/D675.md).
#[test]
fn an_as_of_restore_across_the_accepted_overwrite_gives_no_later_commit() {
    for seed in [14, 39] {
        let report = polled(seed);
        assert_eq!(
            report.reach.get("judge.torn_replace.outside_staged_delete"),
            1
        );
        // The restore met the second content: nothing else here makes one plan again.
        assert!(report.reach.get("restore.during.replanned") >= 1);
    }
}

/// The first file's put is held on its way and lands, but its answer is lost, so the deletion
/// from staging that follows leaves it in doubt (docs/decisions/D435.md). The next start meets
/// an outage and then lying reads, takes the replica's copy for its own torn upload and puts the
/// course's file over it (docs/decisions/D604.md). A restore polled across that replace lists the
/// replica before it and reads the key after.
fn in_doubt(seed: u64) -> RunReport {
    let ops = [
        // As in [`ops`]: files of one length.
        Op::Shrink { pages: 6 },
        Op::UntilPublished,
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Shutdown,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::LandLate(0),
        Op::Restart,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        OUTAGE,
        LYING,
    ];
    let opts = Opts {
        remote_s3: true,
        // The held put goes out in one request, so its answer is still owed when the hand deletes.
        remote_parts: lsr_sim::remote::Parts::new(256, 1),
        restore_polls: 2,
        ..Opts::default()
    };
    run_ops(Seed::new(seed), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"))
}

/// A restore to the key's own id (seed 4) or of the latest state (seed 2) across the replace
/// returns the second content, a committed state. Both failed with "the pages differ from the same
/// restore made when it began" while the runner left a key deleted in doubt out of D604's record,
/// so D670's excuse never applied (found as a fresh simulator seed, 0x48b6d49f4274908b).
#[test]
fn a_restore_across_the_overwrite_of_a_key_deleted_in_doubt_is_judged_with_the_first_content() {
    for seed in [2, 4] {
        let report = in_doubt(seed);
        assert_eq!(report.reach.get("outside_delete.in_doubt"), 1);
        assert_eq!(
            report.reach.get("judge.torn_replace.outside_staged_delete"),
            1
        );
        assert_eq!(report.reach.get("restore.during.newer_landed"), 1);
    }
}

/// The same deletion of the first file's put in doubt, with the reads lying only until the boot
/// has confirmed below the key and before the course's file goes over it. The next read comes
/// back honest and shows a whole file other than the staged one, so the engine stops for another
/// writer: D604's answer when the reads do not lie (BEHAVIOR's BOOT-28). The operator starts it
/// again, its boot refuses the object, and `lsr trust-local` lets it go on (found with the
/// `overlap` option in runs of an earlier form of this history, which failed with "the engine
/// stopped in a drain: OtherWriter"; docs/decisions/D702.md).
#[test]
fn a_stop_after_the_reads_stop_lying_before_the_replace_is_excused() {
    let ops = [
        // As in [`ops`]: files of one length.
        Op::Shrink { pages: 6 },
        Op::UntilPublished,
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Shutdown,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::LandLate(0),
        Op::Restart,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        OUTAGE,
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 2,
        },
        Op::Settle,
    ];
    let opts = Opts {
        remote_s3: true,
        remote_parts: lsr_sim::remote::Parts::new(256, 1),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(2), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 1);
    assert_eq!(
        report.reach.get("stop.other_writer.outside_staged_delete"),
        1
    );
    assert_eq!(report.reach.get("refusal.trust_local"), 1);
    // The replace never landed: the key holds one content.
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_delete"),
        0
    );
}

/// Two files deleted from staging, not one, and the limit docs/decisions/D643.md documents. Every
/// file here holds one page of a two-page database, so the course's second file 4 is as long as
/// the replica's and nothing notices it is never uploaded; its file 5 goes over the replica's 5,
/// which reads torn, and on the replica it follows the first file 4. A restore to 5 then exits 0
/// with the pages of 4, and one to 6 with a database no commit left. Each judge must go on failing
/// this by itself: no excuse covers it.
#[test]
fn two_files_deleted_from_staging_give_a_database_no_commit_left_and_the_judges_say_so() {
    let mut ops = vec![Op::Shrink { pages: 6 }, Op::UntilPublished];
    for _ in 0..4 {
        ops.push(Op::Commit {
            pages: 1,
            grow: false,
        });
        ops.push(Op::UntilPublished);
    }
    ops.extend([
        Op::Shutdown,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::StagingDamage(MetaOp::DeleteNewest),
        OUTAGE,
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 12,
        },
        Op::Restore,
    ]);
    for judges in [
        lsr_sim::Judges {
            oracle: true,
            history: false,
        },
        lsr_sim::Judges {
            oracle: false,
            history: true,
        },
    ] {
        let opts = Opts {
            judges,
            ..Opts::default()
        };
        let failure = run_ops(Seed::new(62), &ops, &opts).expect_err("the documented limit");
        let at_the_key = matches!(
            failure.violation,
            lsr_sim::Violation::RestoreMismatch { target, .. }
                if target == RestoreTarget::Txid(Txid::new(5).unwrap())
        );
        let no_commit = matches!(
            failure.violation,
            lsr_sim::Violation::History(lsr_history::Anomaly::NotInHistory { .. })
        );
        assert_eq!(
            (at_the_key, no_commit),
            (judges.oracle, judges.history),
            "{failure}"
        );
    }
}
