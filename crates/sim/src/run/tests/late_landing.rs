//! What explains a `Latest` restore across a put in doubt that landed late over an id an outside
//! deletion of staging let be staged again (docs/decisions/D630.md): each guard of
//! [`Runner::older_landing_explains`], removed, fails one of these.

use std::num::{NonZeroU32, NonZeroU64};

use lsr_core::RestoreTarget;
use lsr_history::Digest;

use super::*;
use crate::generate::{HttpFault, HttpShape};
use crate::store::RecorderEvent;

/// The history shrunk from nightly seed 0x0000126d6e6ef261, run to after the last landing, with
/// the key holding its older content, the recorder index of the put that landed it, the key's
/// id, what a restore to it builds now (the older content's commit), and what it builds with the
/// newer content put back.
fn landed() -> (Runner, FileKey, usize, Txid, Digest, Digest) {
    let ops = [
        Op::Vacuum { page_size: None },
        Op::Shutdown,
        Op::Spill,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 3,
        },
        Op::Meta(MetaOp::DeleteAll),
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Shutdown,
        Op::LandLate(0),
        Op::Commit {
            pages: 10,
            grow: true,
        },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 4,
        },
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 4,
        },
        Op::LandLate(0),
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        after_restart: crate::AfterRestart::Busy,
        truncate_pages: NonZeroU32::new(7),
        slice_bytes: NonZeroU64::new(256),
        ladder: crate::ladder::Ladder::new(vec![4364, 17456], 52368, 90226, Some(6603), 3754),
        permanent: vec![Condition::UploadsHang],
        restore_polls: 2,
        ..Opts::default()
    };
    let mut runner = Runner::configured(Seed::new(0x0000_126d_6e6e_f261), &opts);
    for op in &ops {
        runner
            .apply_judged(op)
            .unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
    let raw = &runner.w.remote_raw;
    let files = crate::oracle::replica_files(raw);
    let older = crate::oracle::older_held(raw, &files, &runner.w.sent_twice_outside()).unwrap();
    let [one] = older.as_slice() else {
        panic!("one key holds its older content: {older:?}");
    };
    let at = runner
        .w
        .remote_recorder
        .events()
        .iter()
        .rposition(|event| {
            matches!(event, RecorderEvent::Put { key, digest, .. }
                if *key == one.key && *digest == one.held)
        })
        .expect("the put of the older content");
    let id = one.key.range().max();
    let (now, got) = crate::history::restored_digest(raw, RestoreTarget::Txid(id))
        .unwrap()
        .unwrap();
    assert_eq!(got, id);
    let start = one
        .repaired(raw, &files, RestoreTarget::Txid(got))
        .unwrap()
        .expect("the repaired restore")
        .digest;
    assert_ne!(now, start);
    let key = one.key;
    (runner, key, at, got, now, start)
}

#[test]
fn a_restore_across_the_landing_whose_repair_gives_its_start_is_explained() {
    let (runner, _, at, got, now, start) = landed();
    assert!(
        runner
            .older_landing_explains(at, got, Some(start), now)
            .unwrap()
    );
    assert!(runner.older_landing_explains(at, got, None, now).unwrap());
}

/// Pages a restore of the replica as it stands does not build.
#[test]
fn pages_the_replica_does_not_give_are_not_explained() {
    let (runner, _, at, got, _, start) = landed();
    let other = Digest::of_pages(512, std::iter::once(&[7_u8; 512][..]));
    assert!(
        !runner
            .older_landing_explains(at, got, Some(start), other)
            .unwrap()
    );
    assert!(!runner.older_landing_explains(at, got, None, other).unwrap());
}

/// A restore that began after the older content landed saw it at its start: a difference from
/// the start is not this landing's. Past the key to no committed state, it still is.
#[test]
fn a_difference_from_a_start_after_the_landing_is_not_explained() {
    let (runner, _, at, got, now, start) = landed();
    let after = at.saturating_add(1);
    assert!(
        !runner
            .older_landing_explains(after, got, Some(start), now)
            .unwrap()
    );
    assert!(
        runner
            .older_landing_explains(after, got, None, now)
            .unwrap()
    );
}

/// The repair must give back exactly the start's pages, and they must be a committed state.
#[test]
fn a_start_the_repair_does_not_give_is_not_explained() {
    let (runner, _, at, got, now, _) = landed();
    assert!(
        !runner
            .older_landing_explains(at, got, Some(now), now)
            .unwrap()
    );
}

/// A restore that stopped below the key never read it.
#[test]
fn a_restore_below_the_key_is_not_explained() {
    let (runner, key, at, _, _, start) = landed();
    let below = Txid::new(key.range().min().get() - 1).expect("a key above transaction 1");
    let (now, _) =
        crate::history::restored_digest(&runner.w.remote_raw, RestoreTarget::Txid(below))
            .unwrap()
            .unwrap();
    assert!(
        !runner
            .older_landing_explains(at, below, Some(start), now)
            .unwrap()
    );
    assert!(!runner.older_landing_explains(at, below, None, now).unwrap());
}
