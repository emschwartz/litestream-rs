//! The engine stages the bridge `1-2` again over its own landed bridge, after a boot read the
//! landed one torn and the staged copy was then lost (`docs/decisions/D481.md`).

use lsr_core::{Event, StoreOp};
use lsr_sim::generate::{HttpFault, HttpShape, MetaOp, Op};
use lsr_sim::run::{Seen, run_ops};
use lsr_sim::store::RecorderEvent;
use lsr_sim::{FaultShape, Opts, Seed, Target};

/// The next four reads of the replica return its object with a header byte flipped: a boot's
/// judge of the replica's newest file compares the two copies' ends twice and reads the object
/// whole twice, so it takes the object as torn while the staged copy under its key verifies.
fn tail_read_torn() -> impl Iterator<Item = Op> {
    (0..4).map(|ahead| Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Read,
        ahead,
        shape: FaultShape::FlipByteOnRead { at: 8 },
    })
}

/// The first start's bridge `1-2` lands; the put of its cap `3-3` is answered 500 without
/// reaching the bucket, and the cap's staged copy is deleted while the engine is down, so no id
/// past 2 is in doubt. The next boot reads the replica's `1-2` torn, so it confirms nothing,
/// and the staged `1-2` then fails to verify twice: the drop snapshots after 0, which is the
/// bridge `1-2` again with other bytes. A restart whose boot reads the replica's `1-2` torn
/// again leaves the new bridge to be put; its create-only put is refused, and the relist finds
/// the replica's `1-2` whole and other than staging. That object is the engine's own earlier
/// bridge, at ids the takeover record it holds covers: it stands, the staged bridge goes, and
/// the engine bridges above it. Before the fix the running divergence asked only the new
/// process's ledger, and stopped for another writer.
#[test]
fn a_bridge_staged_again_over_its_own_landed_bridge_is_its_own_after_a_restart() {
    let mut ops = vec![Op::HttpFault(HttpFault::Internal(HttpShape::Put))];
    // The boot, the takeover record through 2, the bridge and the cap staged, and one upload
    // pass that lands the bridge and fails the cap.
    ops.extend(std::iter::repeat_n(Op::Tick, 5));
    ops.push(Op::StagingDamage(MetaOp::DeleteNewest));
    ops.extend(tail_read_torn());
    ops.extend([Op::Tick, Op::Meta(MetaOp::FlipOldestByte)]);
    // The cap staged again, the staged bridge refused on two reads and dropped, and the new
    // bridge and its cap staged; the restart comes before the bridge's put.
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops.push(Op::Restart);
    ops.extend(tail_read_torn());
    ops.extend(std::iter::repeat_n(Op::Tick, 4));
    ops.push(Op::Restore);
    let opts = Opts {
        remote_s3: true,
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    let puts = |events: &[RecorderEvent], key: &str| -> Vec<u64> {
        events
            .iter()
            .filter_map(|event| match event {
                RecorderEvent::Put {
                    key: put, digest, ..
                } if put.to_string() == key => Some(*digest),
                RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
            })
            .collect()
    };
    let bridge = "0000/0000000000000001-0000000000000002.ltx";
    // The history happened: the bridge was staged twice with other bytes, and the replica kept
    // the first.
    let staged = puts(&report.staging_events, bridge);
    assert!(
        matches!(staged.as_slice(), [first, second] if first != second),
        "{staged:?}"
    );
    assert_eq!(puts(&report.remote_events, bridge), staged[..1]);
    // The engine dropped its resent bridge and bridged above its own.
    let drops = report
        .seen
        .iter()
        .filter(|seen| matches!(seen, Seen::Event(Event::Resnapshot(_))))
        .count();
    assert_eq!(drops, 2);
    // The second drop is the running divergence after the restart, whose boot kept the staged
    // bridge to send: it read the replica's bridge torn and planned no snapshot.
    let order: Vec<&Event> = report
        .seen
        .iter()
        .filter_map(|seen| {
            if let Seen::Event(event @ (Event::Booted { .. } | Event::Resnapshot(_))) = seen {
                Some(event)
            } else {
                None
            }
        })
        .collect();
    assert!(
        order.windows(3).any(|marks| matches!(
            marks,
            [
                Event::Resnapshot(_),
                Event::Booted { cause: None },
                Event::Resnapshot(_)
            ]
        )),
        "{order:?}"
    );
    assert_eq!(
        puts(
            &report.remote_events,
            "0000/0000000000000003-0000000000000004.ltx"
        )
        .len(),
        1
    );
}
