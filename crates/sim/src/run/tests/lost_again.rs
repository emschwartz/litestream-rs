//! A transaction the replica lost to an outside hand and the engine put again is no longer a loss:
//! a restore that refuses over it afterwards is the engine's doing (docs/decisions/D717.md).

use lsr_core::{ObjectStore, RestoreTarget};

use super::*;
use crate::RecorderEvent;

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

/// A restore of the newest state refuses: the replica has a gap.
fn assert_refused(r: &Runner) {
    let refused = crate::history::restored_digest(&r.w.remote_raw, RestoreTarget::Latest);
    assert!(
        matches!(&refused, Ok(Err(lsr_core::RestoreError::NoPlan(_)))),
        "{refused:?}"
    );
}

fn holds(r: &Runner, id: Txid) -> Vec<FileKey> {
    (r.w.remote_raw.stored().iter().map(|f| f.key))
        .filter(|k| k.range().min() <= id && id <= k.range().max())
        .collect()
}

/// A bucket rollback takes the newest transaction and the engine uploads the next: the gap is the
/// rollback's. The engine then puts the lost id again, in a snapshot. Every file that holds it goes
/// with nothing said, as a wrong delete of the engine's would take them: that gap is not.
#[test]
fn a_gap_over_a_lost_id_put_again_is_no_longer_excused() {
    let opts = Opts {
        allow_stop: true,
        ..Opts::default()
    };
    let mut r = Runner::configured(Seed::new(1), &opts);
    let apply = |r: &mut Runner, ops: &[Op]| {
        for op in ops {
            r.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
        }
    };
    apply(
        &mut r,
        &[commit(), Op::Settle, commit(), Op::UntilPublished],
    );
    apply(&mut r, &[Op::Remote(RemoteOp::RollBack)]);
    let id = *r.w.lost.first().unwrap();
    assert_eq!(holds(&r, id), []);
    apply(&mut r, &[commit(), Op::UntilPublished]);
    assert!(r.w.still_lost().contains(&id));
    assert_refused(&r);
    apply(&mut r, &[Op::Restore]);

    apply(&mut r, &[Op::Settle, Op::ClockJump(60_000), Op::Settle]);
    assert_eq!(r.w.still_lost(), std::collections::BTreeSet::new());
    let again = holds(&r, id);
    assert!(!again.is_empty());
    // An earlier put under the name that the store reported failed says nothing of this one; this
    // one reported failed does, since the engine may delete it.
    for key in &again {
        r.w.remote_recorder.note_rejected(*key);
    }
    assert_eq!(r.w.still_lost(), std::collections::BTreeSet::new());
    apply(&mut r, &[Op::Restore]);
    lsr_core::conformance::block_on(r.w.remote_raw.delete(&again)).unwrap();
    assert_refused(&r);
    let found = r.apply(&Op::Restore).unwrap_err();
    assert!(
        matches!(found, Violation::RestoreRefused { .. }),
        "{found:?}"
    );
}

/// The put the store took at a wrong size is doubted, and the good one after it, under the same
/// name, is not.
#[test]
fn only_the_put_reported_wrong_is_doubted() {
    let opts = Opts {
        allow_stop: true,
        ..Opts::default()
    };
    let mut r = Runner::configured(Seed::new(1), &opts);
    let wrong = Op::StoreFault {
        target: crate::Target::Remote,
        op: lsr_core::StoreOp::Upload,
        ahead: 0,
        shape: crate::FaultShape::SizeMismatch,
    };
    for op in [commit(), Op::Settle, wrong, commit(), Op::UntilPublished] {
        r.apply(&op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
    let events = r.w.remote_recorder.events();
    let doubted = r.w.remote_recorder.doubted_puts();
    let [first] = Vec::from_iter(doubted)[..] else {
        panic!("one put was reported wrong");
    };
    let RecorderEvent::Put { key, .. } = events[first] else {
        panic!("a doubted event is a put");
    };
    let again =
        |event: &RecorderEvent| matches!(event, RecorderEvent::Put { key: put, .. } if *put == key);
    assert!(events[first.saturating_add(1)..].iter().any(again));
}

/// What a bucket rollback takes was changed by another hand, at its place among the recorder's
/// events: a merge sent before it and again after it may read other inputs
/// (docs/decisions/D725.md). The keys it leaves were not.
#[test]
fn a_rollback_changes_the_keys_it_takes_and_no_others() {
    let mut r = Runner::configured(Seed::new(1), &Opts::default());
    for op in [commit(), Op::Settle, commit(), Op::Settle] {
        r.apply(&op).unwrap();
    }
    let before: Vec<FileKey> = r.w.remote_raw.stored().iter().map(|f| f.key).collect();
    assert_eq!(r.w.foreign, []);
    r.apply(&Op::Remote(RemoteOp::RollBack)).unwrap();
    let left: Vec<FileKey> = r.w.remote_raw.stored().iter().map(|f| f.key).collect();
    let mut touched: Vec<FileKey> = r.w.foreign.iter().map(|(_, key)| *key).collect();
    let mut took: Vec<FileKey> = before
        .iter()
        .filter(|k| !left.contains(k))
        .copied()
        .collect();
    touched.sort_unstable();
    took.sort_unstable();
    assert!(!took.is_empty() && !left.is_empty());
    assert_eq!(touched, took);
    let at = r.w.remote_recorder.len();
    assert!(r.w.foreign.iter().all(|(place, _)| *place == at));
}

/// A damaged input a merge failed over goes with the bucket rollback that takes it: a merge of the
/// file put again under its key is no recovery over damage. One the rollback left still stands in
/// the way.
#[test]
fn a_rollback_takes_the_damage_found_in_the_files_it_takes_alone() {
    let left = |id: u64| {
        let mut r = Runner::configured(Seed::new(1), &Opts::default());
        for id in [1, 2] {
            let bytes = crate::testkit::ltx(id, id, 1, 7, None);
            crate::testkit::put(&r.w.remote, 0, id, id, &bytes);
        }
        let key = Some(crate::testkit::fkey(0, id, id));
        let found = FoundDamage { key };
        r.damage_found.insert(lsr_core::Level::ZERO, found);
        r.remote(RemoteOp::RollBack).unwrap();
        r.damage_found.len()
    };
    assert_eq!(left(1), 1);
    assert_eq!(left(2), 0);
}
