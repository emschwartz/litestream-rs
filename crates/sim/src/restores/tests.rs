use lsr_core::{Inventory, KeyTarget, MemStore, PlanOutcome, RestoreTarget, plan};
use proptest::prelude::*;

use super::*;
use crate::testkit::{ltx, put, txid};

/// A listing of `files` (level, first and last transaction); the planner reads names alone.
fn listing<'a>(files: impl Iterator<Item = &'a (u8, u64, u64)>) -> Inventory {
    let store = MemStore::new();
    for (level, min, max) in files {
        put(&store, *level, *min, *max, &[0]);
    }
    block_on(Inventory::load(&store)).unwrap()
}

/// A file of levels 0 to 2 or 9 within transactions 1 to 20.
fn file() -> impl Strategy<Value = (u8, u64, u64)> {
    (
        prop::sample::select(vec![0_u8, 1, 2, 9]),
        1_u64..=20,
        0_u64..6,
    )
        .prop_map(|(level, min, len)| (level, min, min.saturating_add(len).min(20)))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// The locality the reuse rests on: the plan to a transaction is the same over the whole
    /// listing as over the files that end at or before it, so two listings that agree on
    /// those files plan it alike, whatever lies past it.
    #[test]
    fn a_plan_to_a_transaction_reads_only_the_files_that_end_by_it(
        snapshot in 1_u64..=20,
        files in prop::collection::vec(file(), 0..24),
    ) {
        let mut all = files;
        all.push((9, 1, snapshot));
        let whole = listing(all.iter());
        let mut planned = 0_u32;
        for t in 1..=20 {
            let target = KeyTarget::Txid(txid(t));
            let full = plan(&whole, target);
            let prefix = plan(&listing(all.iter().filter(|(_, _, max)| *max <= t)), target);
            if matches!(full, PlanOutcome::Plan(_)) || matches!(prefix, PlanOutcome::Plan(_)) {
                prop_assert_eq!(&full, &prefix, "transaction {}", t);
                planned = planned.saturating_add(1);
            }
        }
        prop_assert!(planned > 0, "the snapshot's own transaction always plans");
    }
}

/// A snapshot of transaction 1 and a level-0 file for each of 2 through `newest`, each
/// filling page 1 with its own transaction id.
fn replica(newest: u64) -> (MemStore, Bucket) {
    let store = MemStore::new();
    put(&store, 9, 1, 1, &ltx(1, 1, 1, 1, None));
    for t in 2..=newest {
        put(
            &store,
            0,
            t,
            t,
            &ltx(t, t, 1, u8::try_from(t).unwrap(), None),
        );
    }
    (store.clone(), Bucket::Mem(store))
}

/// Every transaction from 1 to `newest`, as the sweep asks, each held to the answer a restore
/// of its own gives.
fn sweep(restores: &Restores, remote: &Bucket, newest: u64) {
    for t in 1..=newest {
        let target = RestoreTarget::Txid(txid(t));
        let got = restores.restore(remote, target).unwrap().unwrap();
        let (want, _) = run(remote, target).unwrap().unwrap();
        assert_eq!(got, want, "transaction {t}");
        assert_eq!(got.reached, txid(t));
    }
}

/// The work a check does: the first check restores every chain, the history judge's sweep after
/// the oracle's in the same check runs none, and the next check runs only the chain that is new.
#[test]
fn a_chain_is_restored_once_and_its_answer_reused_after() {
    let restores = Restores::default();
    let (store, remote) = replica(6);
    restores.begin(&remote);
    sweep(&restores, &remote, 6);
    assert_eq!(
        restores.counts(),
        (6, 0),
        "the first sweep restores every chain"
    );
    sweep(&restores, &remote, 6);
    assert_eq!(
        restores.counts(),
        (6, 6),
        "the second judge reuses every answer"
    );
    restores.end();
    put(&store, 0, 7, 7, &ltx(7, 7, 1, 7, None));
    restores.begin(&remote);
    sweep(&restores, &remote, 7);
    assert_eq!(
        restores.counts(),
        (7, 12),
        "the next check restores only the new chain"
    );
}

/// The canary for the key: a file put again with other bytes of the same length is a chain the
/// engine has not restored, so every transaction whose chain holds it restores again and
/// answers with the new bytes.
#[test]
fn a_file_put_again_with_other_bytes_is_restored_again() {
    let restores = Restores::default();
    let (store, remote) = replica(5);
    restores.begin(&remote);
    sweep(&restores, &remote, 5);
    restores.end();
    let before = store.stored();
    put(&store, 0, 3, 3, &ltx(3, 3, 1, 77, None));
    assert_eq!(
        store.stored(),
        before,
        "the same key, size and created-at time"
    );
    restores.begin(&remote);
    sweep(&restores, &remote, 5);
    assert_eq!(
        restores.counts(),
        (8, 2),
        "transactions 3 to 5 restore again, 1 and 2 are reused"
    );
}

/// Between checks the store may change under any answer, so nothing is reused.
#[test]
fn nothing_is_reused_between_checks() {
    let restores = Restores::default();
    let (_, remote) = replica(3);
    restores.begin(&remote);
    sweep(&restores, &remote, 3);
    restores.end();
    sweep(&restores, &remote, 3);
    assert_eq!(restores.counts(), (6, 0));
}

/// A chain stopped by an unusable file stops the same way until a listed file changes, so the
/// sweeps after the first answer it from the first, as they do a chain that built a database:
/// every transaction whose chain holds the bad file asked the restore to read the whole chain up
/// to it, once per judge per check.
#[test]
fn a_chain_stopped_by_a_bad_file_is_answered_once() {
    let restores = Restores::default();
    let (store, remote) = replica(5);
    put(&store, 0, 3, 3, &[0; 8]);
    let ask = || {
        for t in 1..=5 {
            let asked = restores
                .restore(&remote, RestoreTarget::Txid(txid(t)))
                .unwrap();
            match asked {
                Ok(_) => assert!(t < 3, "transaction {t} holds the bad file"),
                Err(Refused::Unusable { key, .. }) => {
                    assert!(t >= 3, "transaction {t} does not hold the bad file");
                    assert_eq!(key.range().min(), txid(3));
                }
                Err(other) => panic!("transaction {t}: {other}"),
            }
        }
    };
    restores.begin(&remote);
    ask();
    assert_eq!(
        restores.counts(),
        (5, 0),
        "the first sweep runs every restore"
    );
    ask();
    assert_eq!(
        restores.counts(),
        (5, 5),
        "the second answers every one, the failed too"
    );
}
