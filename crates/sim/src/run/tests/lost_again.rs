//! A transaction the replica lost to an outside hand and the engine put again is no longer a loss:
//! a restore that refuses over it afterwards is the engine's doing (docs/decisions/D717.md).

use lsr_core::{ObjectStore, RestoreTarget};

use super::*;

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
    apply(&mut r, &[Op::Restore]);
    lsr_core::conformance::block_on(r.w.remote_raw.delete(&again)).unwrap();
    assert_refused(&r);
    let found = r.apply(&Op::Restore).unwrap_err();
    assert!(
        matches!(found, Violation::RestoreRefused { .. }),
        "{found:?}"
    );
}
