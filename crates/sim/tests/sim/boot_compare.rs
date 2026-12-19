//! A boot whose staged newest file differs from the replica's reads the replica's copy whole
//! (docs/decisions/D738.md).

use std::num::{NonZeroU32, NonZeroU64};

use lsr_core::{Event, SnapshotCause};
use lsr_sim::cost::Profile;
use lsr_sim::generate::MetaOp;
use lsr_sim::run::{Seen, run_ops};
use lsr_sim::sqlite::CrashKind;
use lsr_sim::{Op, Opts, Seed};

/// The engine sent its first file, the 600 pages of the database (about 300 KB, past a quarter
/// of the bound's 1 MiB read), and the staged copy of it was rewritten without its WAL origin:
/// still a file that verifies, and not the replica's. The restart finds the two copies different
/// and reads the replica's whole to verify it, a chunk of it to compare, and the whole again to
/// decide the difference, with the recovery's own read of it on top. That is more than a tick's
/// bytes and its 1 MiB read, and no more than the boot may spend on the replica's newest file
/// (`lsr_sim::cost::Spare`, D738): the tick's cost judge passes it.
#[test]
fn a_boot_over_a_differing_staged_copy_of_a_large_file_is_judged_within_its_spare() {
    let ops = [
        Op::UntilPublished,
        Op::StagingDamage(MetaOp::StripNewestOrigin),
        Op::Crash(CrashKind::Process),
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    let opts = Opts {
        record: true,
        first_db_pages: NonZeroU32::new(600),
        slice_bytes: NonZeroU64::new(64 << 10),
        cost: Some(Profile::DEFAULT),
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    // The boot found the copies different and snapshotted over them: it took the path that reads
    // the replica's copy whole.
    assert!(report.seen.iter().any(|seen| matches!(
        seen,
        Seen::Event(Event::Booted {
            cause: Some(SnapshotCause::NewestStagedFileUnreadable)
        })
    )));
}
