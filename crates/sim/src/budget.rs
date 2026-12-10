//! Budgets over a whole run: what the replica cost, against what a correct
//! engine needs. None of these breaks a restore, so the data oracle cannot
//! see them, but each is real money on a bucket: a compaction that re-merges
//! a whole level each interval, a read per file per listing, a rewrite loop.
//!
//! The arithmetic, done once here:
//!
//! - Compaction merges each file of a level into the next level once: a run
//!   above the destination's newest file becomes one output, and an output
//!   holds each page of its inputs at most once (newest wins). So the bytes
//!   of the distinct keys put at level `k` (1 to 8) are at most those put at
//!   level `k - 1`, plus one header and trailer per output ([`PER_FILE`]).
//!   A key put twice counts once, at its largest: a retry after a crash
//!   rewrites the same output (the cost of a crash, not amplification), and
//!   a rewind or a rollback puts a key again over a history the levels below
//!   were rewritten with too, from inputs no larger than their largest. A
//!   key ending at a transaction a bucket rollback took is left out at every
//!   level: the history rebuilt past the loss re-merges what the lost files
//!   held under other keys (`1-1` after `1-2` was rolled back), which is the
//!   cost of the loss, not amplification. Such a key still counts when a
//!   counted file one level up was merged from it (level-1 `2-5` from level-0 `2`
//!   to `5` before a rollback took `2` to `4`): that file's bytes came from it.
//!   Likewise a key the store rejected after it may have published it (taken at another
//!   size, refused against its checksum) is left out once the engine deleted it and then put
//!   a wider key from the same start at its level: it merged the inputs again, and inputs
//!   that arrived meanwhile joined the rebuilt output (level-2 `56-5b`
//!   taken short, deleted, then `56-5c` from level-1 `56-5b` and `5c`). That is the
//!   cost of the fault, as a retry under the same key is. A rejected key the engine kept (a
//!   read-back found it sound, a retry wrote it again) or deleted only after the wider put
//!   still counts, and so does any key the store took cleanly, so a re-merge of a sound
//!   output stays over the limit.
//! - A compaction reads each input once, in chunks larger than any file the
//!   simulator writes (a level-1 compaction first reads each input's trailer
//!   from the replica to compare it with the staged copy, then the whole
//!   input from one of the two); a boot reads back the newest file of each level and
//!   the replica's newest level-0 file, a header first then the file. A level-1 compaction
//!   that a restart came before is begun again after the boot, and reads the trailer of each
//!   input an earlier process put from the replica again: a new process holds no token for
//!   such a file (`docs/decisions/D236.md`). Its inputs are the level-0 files no level-1 file
//!   covers ([`Spent::boot_inputs`]). So replica reads are at most two per compaction input,
//!   plus [`READS_PER_BOOT`] per boot, plus one per level-0 file pending at each boot, plus one per
//!   fault that failed a call (each such failure is retried), plus the restore a boot with an
//!   empty staging directory may make to compare the database with the replica
//!   ([`Spent::restores`]), plus
//!   [`READS_PER_DEGRADED_RETRY`] per retry of a degraded task (a retry of a persistent
//!   cause such as a page size change compares the replica's newest file again; the
//!   doubling wait bounds how often), plus what one merge reads of each input of a compaction over
//!   a file the store damaged ([`reads_per_input`]), at each retry that maintenance reports
//!   `RemoteCorrupt`, no more retries than Go's
//!   once a level interval ([`CorruptRetries`]: a body damaged behind a sound header and tail is
//!   found only by a whole read, and the compaction that read it runs again at each retry,
//!   `docs/decisions/D272.md` and D458).
//! - Each file needs one commit; a failed or ambiguous commit is retried. So
//!   replica commits are at most two per distinct key put plus one per
//!   fault hit and crash, and one per second read that was refused or gave other bytes (a
//!   fault on the staging directory the store met while reading a part back fails the
//!   commit that asked).

use std::collections::{BTreeMap, BTreeSet};

use lsr_core::{FileKey, Level};
use lsr_ltx::{Timestamp, Txid};

use crate::oracle::{Bound, Violation, within};
use crate::store::{RecorderCounts, RecorderEvent};

/// The header, page index and trailer of one LTX file, with slack for the
/// compressor's framing.
pub const PER_FILE: u64 = 1024;

/// Reads one boot may make of the replica: a header and a body for the
/// newest file of each of the ten levels, and the upload lane's read-back.
pub const READS_PER_BOOT: u64 = 24;

/// Reads one retry of a degraded task may make of the replica: a header and
/// the newest file it names.
pub const READS_PER_DEGRADED_RETRY: u64 = 2;

/// Reads of one replica file by a restore of the replica's state: a header and the body.
pub const READS_PER_RESTORED_FILE: u64 = 2;

/// What a run did besides its recorder's events.
#[derive(Clone, Copy, Debug, Default)]
pub struct Spent {
    /// Boots and crashes (each crash is followed by a boot), boots that
    /// listed the replica and failed (each is tried again), and changes that
    /// took the replica's newest file away (each costs a relist, no more than a boot).
    pub boots: u64,
    /// Calls a scheduled fault failed or changed.
    pub fault_hits: u64,
    /// Ticks that reported a task degraded: each is one retry.
    pub degraded_retries: u64,
    /// The replica files a restore of its whole state could read, summed over every tick that
    /// began unbooted with nothing staged. Such a boot may compare the database with the replica
    /// (`docs/decisions/D170.md`), which restores the replica's latest state: each file is read
    /// at most [`READS_PER_RESTORED_FILE`] times, and a boot that fails or stops makes the
    /// comparison again at its next start.
    pub restores: u64,
    /// The level-0 files on the replica that no level-1 file covers, summed over every tick that
    /// began unbooted: the inputs of the level-1 compaction the new process begins, each of whose
    /// trailers it may read once from the replica.
    pub boot_inputs: u64,
    /// The reads charged by [`CorruptRetries`]: each retry of a compaction over a file the
    /// store damaged merges its inputs again, reading each as one merge does
    /// ([`reads_per_input`]), until the merge reaches the damaged file and refuses it
    /// (`docs/decisions/D458.md`).
    pub corrupt_reads: u64,
}

/// The read charge for retries of a compaction over a file the store damaged
/// (`docs/decisions/D458.md`). Each tick that maintenance reports `RemoteCorrupt` and whose
/// reads touched a damaged key at level `k` is a retry of the compaction into `k + 1`, and is
/// charged that compaction's inputs, at most once a level interval since its last charged retry,
/// as Go runs that compaction once an interval. A retry sooner is charged nothing; a slow spell
/// banks no credit for a later burst.
#[derive(Debug, Default)]
pub struct CorruptRetries {
    /// By destination level: when its last retry was charged.
    charged: BTreeMap<Level, Timestamp>,
    /// The reads charged over the run.
    reads: u64,
}

impl CorruptRetries {
    /// Charges a retry of the compaction into `destination` at `now`, over `inputs` inputs, when
    /// the level's `interval_ms` allows one more. Returns whether it was charged.
    pub fn charge(
        &mut self,
        destination: Level,
        inputs: u64,
        interval_ms: u64,
        now: Timestamp,
    ) -> bool {
        if let Some(last) = self.charged.get(&destination) {
            let since =
                u64::try_from(now.saturating_duration_since(*last).as_millis()).unwrap_or(u64::MAX);
            if since < interval_ms {
                return false;
            }
        }
        self.charged.insert(destination, now);
        self.reads = self
            .reads
            .saturating_add(inputs.saturating_mul(reads_per_input(destination)));
        true
    }

    /// A new process started: Go runs each level's compaction at once when it starts, so the
    /// first retry of each level after this is charged whatever came before.
    pub fn process_started(&mut self) {
        self.charged.clear();
    }

    /// The reads charged so far ([`Spent::corrupt_reads`]).
    #[must_use]
    pub const fn reads(&self) -> u64 {
        self.reads
    }
}

/// Whether an attempt's `reads` show a merge of a level whose `pending` inputs (oldest first)
/// hold a `damaged` one (`docs/decisions/D458.md`): a damaged input read whole that is not its
/// level's newest file, or that was read beside another of the level's inputs. A boot's checks
/// read only a level's newest file whole, and nothing beside it at that level; a merge that stops
/// at the damaged file may have read none of the others to its end.
#[must_use]
pub fn merged(pending: &[FileKey], damaged: &[FileKey], reads: &crate::store::Reads) -> bool {
    pending
        .iter()
        .filter(|key| damaged.contains(key) && reads.whole.contains(key))
        .any(|key| {
            pending.last() != Some(key)
                || pending
                    .iter()
                    .any(|other| other != key && reads.opened.contains(other))
        })
}

/// The damaged input a failed merge over `pending` found, as an attempt's `reads` show it: the
/// only `damaged` input it read whole. With more than one, the merge stopped at one of them and
/// the store's record cannot say which; with none, it found nothing the store damaged.
#[must_use]
pub fn found(
    pending: &[FileKey],
    damaged: &[FileKey],
    reads: &crate::store::Reads,
) -> Option<FileKey> {
    let mut read = pending
        .iter()
        .filter(|key| damaged.contains(key) && reads.whole.contains(key));
    match (read.next(), read.next()) {
        (Some(only), None) => Some(*only),
        (Some(_), Some(_)) | (None, _) => None,
    }
}

/// What one merge into `destination` reads of each input from the replica, in files smaller
/// than the read chunk (every file the simulator writes is): the whole input in one read, and
/// for a level-1 merge first the input's trailer, which it compares with the staged copy
/// (`docs/decisions/D236.md`). Go opens each input once; a merge that read an input again, to
/// check it before merging, would overrun this.
#[must_use]
pub fn reads_per_input(destination: Level) -> u64 {
    if destination.get() == 1 { 2 } else { 1 }
}

/// Judges the run's replica costs.
///
/// # Errors
/// The first [`Violation::ResourceBound`].
///
/// `foreign` is every file another writer put straight into the replica, with
/// its size: no recorder saw it, but the engine may compact it, so it counts
/// toward the bytes of its level. `rejected` is every key whose commit the store reported
/// failed or wrong after it may have published it ([`crate::store::FaultHandle::rejected`]).
pub fn check(
    events: &[RecorderEvent],
    counts: RecorderCounts,
    spent: Spent,
    lost: &BTreeSet<Txid>,
    rejected: &BTreeSet<FileKey>,
    foreign: &[(FileKey, u64)],
) -> Result<(), Violation> {
    let mut last: BTreeMap<FileKey, u64> = BTreeMap::new();
    for event in events {
        if let RecorderEvent::Put { key, size, .. } = event {
            let slot = last.entry(*key).or_insert(0);
            *slot = (*slot).max(*size);
        }
    }
    let mut sized = last.clone();
    for (key, size) in foreign {
        let slot = sized.entry(*key).or_insert(0);
        *slot = (*slot).max(*size);
    }
    level_bytes(&sized, lost, &rebuilt(events, rejected))?;
    let inputs = compaction_inputs(&sized);
    let reads = inputs
        .saturating_mul(2)
        .saturating_add(spent.boots.saturating_add(1).saturating_mul(READS_PER_BOOT))
        .saturating_add(spent.boot_inputs)
        .saturating_add(spent.fault_hits)
        .saturating_add(
            spent
                .degraded_retries
                .saturating_mul(READS_PER_DEGRADED_RETRY),
        )
        .saturating_add(spent.restores.saturating_mul(READS_PER_RESTORED_FILE))
        .saturating_add(spent.corrupt_reads);
    within(Bound::ReadCalls, counts.reads, reads)?;
    let keys = u64::try_from(last.len()).unwrap_or(u64::MAX);
    let commits = keys
        .saturating_mul(2)
        .saturating_add(spent.fault_hits)
        .saturating_add(spent.boots)
        .saturating_add(counts.rereads_refused)
        .saturating_add(counts.rereads_differing);
    within(Bound::CommitCalls, counts.commits, commits)
}

fn level_bytes(
    sized: &BTreeMap<FileKey, u64>,
    lost: &BTreeSet<Txid>,
    rebuilt: &BTreeSet<FileKey>,
) -> Result<(), Violation> {
    let mut bytes = [0_u64; 10];
    let mut files = [0_u64; 10];
    for (key, size) in sized
        .iter()
        .filter(|(key, _)| counted(key, sized, lost, rebuilt))
    {
        let level = usize::from(key.level().get());
        if let (Some(b), Some(f)) = (bytes.get_mut(level), files.get_mut(level)) {
            *b = b.saturating_add(*size);
            *f = f.saturating_add(1);
        }
    }
    for level in 1..=8_usize {
        let below = bytes.get(level.saturating_sub(1)).copied().unwrap_or(0);
        let outputs = files.get(level).copied().unwrap_or(0);
        let limit = below.saturating_add(outputs.saturating_mul(PER_FILE));
        within(
            Bound::LevelBytes,
            bytes.get(level).copied().unwrap_or(0),
            limit,
        )?;
    }
    Ok(())
}

/// Whether `key` counts toward its level's bytes: it ends at a transaction no
/// rollback took, or a counted file one level up was merged from it (its
/// range lies inside that file's), so the bytes that file holds are charged
/// to the inputs it read. A key in `rebuilt` never counts.
fn counted(
    key: &FileKey,
    last: &BTreeMap<FileKey, u64>,
    lost: &BTreeSet<Txid>,
    rebuilt: &BTreeSet<FileKey>,
) -> bool {
    if rebuilt.contains(key) {
        return false;
    }
    if !lost.contains(&key.range().max()) {
        return true;
    }
    // A wider key at the same level from the same start replaced it: the history rebuilt past
    // the loss merged its range again (level-1 `1-2` over a rolled-back `1-1`), and an output
    // one level up that holds its range was merged from the replacement, not from it.
    let superseded = last.keys().any(|other| {
        other != key
            && other.level() == key.level()
            && other.range().min() == key.range().min()
            && other.range().max() > key.range().max()
    });
    if superseded {
        return false;
    }
    let above = key.level().get().saturating_add(1);
    (1..=8).contains(&above)
        && last.keys().any(|output| {
            output.level().get() == above
                && output.range().min() <= key.range().min()
                && key.range().max() <= output.range().max()
                && counted(output, last, lost, rebuilt)
        })
}

/// The `rejected` keys the engine deleted and then replaced, at their level, with a wider key from
/// the same start put after the delete: an output the store rejected, rebuilt over inputs that
/// arrived meanwhile, and not put again since. A rejected key never deleted, or put again before
/// the wider key, was kept
/// (a read-back found it sound, or a retry rewrote it), so a wider key over it is a re-merge.
fn rebuilt(events: &[RecorderEvent], rejected: &BTreeSet<FileKey>) -> BTreeSet<FileKey> {
    let mut deleted: BTreeSet<FileKey> = BTreeSet::new();
    let mut rebuilt = BTreeSet::new();
    for event in events {
        match event {
            RecorderEvent::Put { key, .. } => {
                deleted.remove(key);
                rebuilt.remove(key);
                rebuilt.extend(deleted.iter().filter(|gone| {
                    gone.level() == key.level()
                        && gone.range().min() == key.range().min()
                        && gone.range().max() < key.range().max()
                }));
            }
            RecorderEvent::Delete { keys, .. } => {
                deleted.extend(keys.iter().filter(|key| rejected.contains(key)));
            }
        }
    }
    rebuilt
}

/// For every key put at levels 1 to 8, the keys one level down that lie
/// inside its range: the inputs it could have been merged from.
fn compaction_inputs(last: &BTreeMap<FileKey, u64>) -> u64 {
    let mut inputs = 0_u64;
    for output in last.keys().filter(|k| (1..=8).contains(&k.level().get())) {
        let below = output.level().get().saturating_sub(1);
        let range = output.range();
        let within_range = last
            .keys()
            .filter(|k| k.level().get() == below)
            .filter(|k| range.min() <= k.range().min() && k.range().max() <= range.max())
            .count();
        inputs = inputs.saturating_add(u64::try_from(within_range).unwrap_or(u64::MAX));
    }
    inputs
}

#[cfg(test)]
mod tests {
    use lsr_core::Level;
    use lsr_ltx::{Timestamp, TxidRange};

    use super::*;

    fn key(level: u8, min: u64, max: u64) -> FileKey {
        let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
        FileKey::new(Level::new(level).unwrap(), range)
    }

    fn put(key: FileKey, size: u64) -> RecorderEvent {
        RecorderEvent::Put {
            key,
            mode: lsr_core::WriteMode::New,
            header: None,
            origin: None,
            created_at: Timestamp::from_unix_millis(0),
            size,
            digest: 0,
            begun: Timestamp::from_unix_millis(0),
            at: Timestamp::from_unix_millis(0),
            high: Timestamp::from_unix_millis(0),
        }
    }

    fn delete(key: FileKey) -> RecorderEvent {
        RecorderEvent::Delete {
            keys: vec![key],
            at: Timestamp::from_unix_millis(0),
            high: Timestamp::from_unix_millis(0),
        }
    }

    /// Another writer's file reaches level 0 without passing a recorder; a
    /// level 1 compacted from it is as large as it, not a level grown from
    /// nothing.
    #[test]
    fn another_writers_file_counts_toward_its_level() {
        let big = PER_FILE * 8;
        let events = [put(key(0, 1, 1), 100), put(key(1, 1, 2), big)];
        let lost = BTreeSet::new();
        let spent = Spent::default();
        let counts = RecorderCounts::default();
        assert!(check(&events, counts, spent, &lost, &BTreeSet::new(), &[]).is_err());
        let foreign = [(key(0, 2, 2), big)];
        assert_eq!(
            check(&events, counts, spent, &lost, &BTreeSet::new(), &foreign),
            Ok(())
        );
    }

    /// Swarm seed 0x70f: a rollback took transaction 1, the level-1 `1-1` merged before it was
    /// replaced by `1-2` after it, and level 2 holds `1-2`. The rolled-back `1-1` was counted at
    /// level 1 beside its replacement, as if `1-2` at level 2 had been merged from it, and level
    /// 1 came out over level 0's bytes.
    #[test]
    fn a_rolled_back_output_replaced_at_its_level_counts_once() {
        let events = [
            put(key(0, 1, 1), 4370),
            put(key(0, 2, 2), 660),
            put(key(1, 1, 1), 4370),
            put(key(1, 1, 2), 3874),
            put(key(2, 1, 2), 3874),
        ];
        let lost = BTreeSet::from([Txid::new(1).unwrap()]);
        let counts = RecorderCounts::default();
        assert_eq!(
            check(
                &events,
                counts,
                Spent::default(),
                &lost,
                &BTreeSet::new(),
                &[]
            ),
            Ok(())
        );
    }

    /// Seed 0x4921363d538660c0: the store took the level-2 output `1-1` at another size, the
    /// engine deleted it and merged level 1 again into `1-2` once `2` had arrived there. The
    /// rejected `1-1` is the fault's cost and is left out; the same two outputs with no
    /// rejection are a re-merge of a sound file, and stay over the limit.
    #[test]
    fn a_rejected_output_rebuilt_wider_at_its_level_counts_once() {
        let events = [
            put(key(0, 1, 1), 4000),
            put(key(0, 2, 2), 660),
            put(key(1, 1, 1), 4000),
            put(key(1, 2, 2), 660),
            put(key(2, 1, 1), 4000),
            delete(key(2, 1, 1)),
            put(key(2, 1, 2), 4000),
        ];
        let lost = BTreeSet::new();
        let counts = RecorderCounts::default();
        let rejected = BTreeSet::from([key(2, 1, 1)]);
        assert_eq!(
            check(&events, counts, Spent::default(), &lost, &rejected, &[]),
            Ok(())
        );
        let clean = BTreeSet::new();
        assert!(check(&events, counts, Spent::default(), &lost, &clean, &[]).is_err());
    }

    /// A rejected output the engine kept (a read-back found it sound, or a retry wrote it again)
    /// and then merged again into a wider key at its level is a re-merge, not a rebuild: it
    /// counts, whether it was never deleted or deleted only after the wider key.
    #[test]
    fn a_rejected_output_kept_and_merged_again_counts() {
        let start = [
            put(key(0, 1, 1), 4000),
            put(key(0, 2, 2), 660),
            put(key(1, 1, 1), 4000),
            put(key(1, 2, 2), 660),
            put(key(2, 1, 1), 4000),
        ];
        let lost = BTreeSet::new();
        let counts = RecorderCounts::default();
        let rejected = BTreeSet::from([key(2, 1, 1)]);
        let wider = put(key(2, 1, 2), 4000);
        let kept: Vec<_> = start.iter().cloned().chain([wider.clone()]).collect();
        assert!(check(&kept, counts, Spent::default(), &lost, &rejected, &[]).is_err());
        let late = [wider, delete(key(2, 1, 1))];
        let deleted_after: Vec<_> = start.iter().cloned().chain(late).collect();
        assert!(
            check(
                &deleted_after,
                counts,
                Spent::default(),
                &lost,
                &rejected,
                &[]
            )
            .is_err()
        );
        let rewritten = [
            delete(key(2, 1, 1)),
            put(key(2, 1, 1), 4000),
            put(key(2, 1, 2), 4000),
        ];
        let again: Vec<_> = start.iter().cloned().chain(rewritten).collect();
        assert!(check(&again, counts, Spent::default(), &lost, &rejected, &[]).is_err());
        let after = [
            delete(key(2, 1, 1)),
            put(key(2, 1, 2), 4000),
            put(key(2, 1, 1), 4000),
        ];
        let put_after: Vec<_> = start.iter().cloned().chain(after).collect();
        assert!(check(&put_after, counts, Spent::default(), &lost, &rejected, &[]).is_err());
    }

    /// A boot with nothing staged may restore the replica's state to compare it with the database
    /// (D170): reads within the files it could read pass, one more fails.
    #[test]
    fn restores_for_an_identity_check_are_charged_per_file() {
        let spent = Spent {
            restores: 130,
            ..Spent::default()
        };
        let allowed = READS_PER_BOOT + 130 * READS_PER_RESTORED_FILE;
        let lost = BTreeSet::new();
        let at = |reads| RecorderCounts {
            reads,
            ..RecorderCounts::default()
        };
        assert_eq!(
            check(&[], at(allowed), spent, &lost, &BTreeSet::new(), &[]),
            Ok(())
        );
        assert!(check(&[], at(allowed + 1), spent, &lost, &BTreeSet::new(), &[]).is_err());
    }

    /// Boots that fail one after another each read the replica. Reads within what they allow
    /// pass; one more fails.
    #[test]
    fn repeated_failed_boots_pass_within_their_reads_and_fail_past_them() {
        let boots = 5;
        let spent = Spent {
            boots,
            ..Spent::default()
        };
        let allowed = (boots + 1) * READS_PER_BOOT;
        let lost = BTreeSet::new();
        let at = |reads| RecorderCounts {
            reads,
            ..RecorderCounts::default()
        };
        assert_eq!(
            check(&[], at(allowed), spent, &lost, &BTreeSet::new(), &[]),
            Ok(())
        );
        assert!(check(&[], at(allowed + 1), spent, &lost, &BTreeSet::new(), &[]).is_err());
    }

    /// Restarts come faster than a level-1 compaction lands, so each new process begins it again
    /// and reads the trailer of every pending level-0 input from the replica, holding no token for
    /// files an earlier process put (fresh simulator seed 0x4d3c7de374a2d3d8, two holds and
    /// thirty-odd restarts). The budget charged those reads only to a compaction that landed.
    /// Reads within a trailer per file pending at each boot pass; one more fails.
    #[test]
    fn a_compaction_begun_again_after_each_boot_is_charged_its_trailer_reads() {
        let events: Vec<RecorderEvent> = (1..=40).map(|n| put(key(0, n, n), 162)).collect();
        let boots = 30;
        let spent = Spent {
            boots,
            boot_inputs: (boots + 1) * 40,
            ..Spent::default()
        };
        let allowed = (boots + 1) * (READS_PER_BOOT + 40);
        let lost = BTreeSet::new();
        let at = |reads| RecorderCounts {
            reads,
            ..RecorderCounts::default()
        };
        assert_eq!(
            check(&events, at(allowed), spent, &lost, &BTreeSet::new(), &[]),
            Ok(())
        );
        assert!(
            check(
                &events,
                at(allowed + 1),
                spent,
                &lost,
                &BTreeSet::new(),
                &[]
            )
            .is_err()
        );
    }

    /// A hundred level-0 files, a level-1 file over every ten, and ten boots that each find at
    /// most ten files pending. An engine that read the pending trailers again at each of the ten
    /// ticks of every boot, instead of once a boot, makes a thousand reads the design never
    /// needs: the budget allows each boot only what was pending at it, so they overrun. (A
    /// trailer per level-0 file the run ever put, per boot, would have allowed them.)
    #[test]
    fn trailers_read_again_every_tick_overrun_the_budget() {
        let mut events: Vec<RecorderEvent> = (1..=100).map(|n| put(key(0, n, n), 162)).collect();
        events.extend((0..10).map(|k| put(key(1, k * 10 + 1, k * 10 + 10), 1_000)));
        let boots = 10;
        let spent = Spent {
            boots,
            boot_inputs: boots * 10,
            ..Spent::default()
        };
        let needed = 100 * 2 + (boots + 1) * READS_PER_BOOT + boots * 10;
        let lost = BTreeSet::new();
        let at = |reads| RecorderCounts {
            reads,
            ..RecorderCounts::default()
        };
        assert_eq!(
            check(&events, at(needed), spent, &lost, &BTreeSet::new(), &[]),
            Ok(())
        );
        let every_tick = boots * 10 * 10;
        assert!(
            check(
                &events,
                at(needed + every_tick),
                spent,
                &lost,
                &BTreeSet::new(),
                &[]
            )
            .is_err()
        );
        assert!(needed + every_tick <= needed - boots * 10 + (boots + 1) * 100);
    }

    /// Maintenance degraded `RemoteCorrupt` forty times on a compaction of seven inputs, one of
    /// them damaged by the store: each retry of the level-1 merge reads the seven again, each trailer
    /// and then each whole. Reads within two per input a retry pass; one more fails, and the same
    /// reads with nothing damaged fail too.
    #[test]
    fn each_retry_of_a_merge_over_a_damaged_input_is_charged_its_inputs() {
        let retries = 40;
        let spent = Spent {
            degraded_retries: retries,
            corrupt_reads: retries * 7 * reads_per_input(Level::new(1).unwrap()),
            ..Spent::default()
        };
        let allowed = READS_PER_BOOT + retries * (READS_PER_DEGRADED_RETRY + 7 * 2);
        let lost = BTreeSet::new();
        let at = |reads| RecorderCounts {
            reads,
            ..RecorderCounts::default()
        };
        assert_eq!(
            check(&[], at(allowed), spent, &lost, &BTreeSet::new(), &[]),
            Ok(())
        );
        assert!(check(&[], at(allowed + 1), spent, &lost, &BTreeSet::new(), &[]).is_err());
        let undamaged = Spent {
            corrupt_reads: 0,
            ..spent
        };
        assert!(check(&[], at(allowed), undamaged, &lost, &BTreeSet::new(), &[]).is_err());
    }

    /// Go runs a level's compaction once an interval, so a retry of one over a damaged input is
    /// charged no more often than once an interval since the last charged one, and another level
    /// keeps its own.
    #[test]
    fn retries_over_a_damaged_input_are_charged_at_most_once_an_interval() {
        let level = |n| Level::new(n).unwrap();
        let at = Timestamp::from_unix_millis;
        let mut retries = CorruptRetries::default();
        assert!(retries.charge(level(1), 7, 30_000, at(0)));
        assert!(!retries.charge(level(1), 7, 30_000, at(10_000)));
        assert!(!retries.charge(level(1), 7, 30_000, at(29_999)));
        assert!(retries.charge(level(1), 7, 30_000, at(30_000)));
        assert!(!retries.charge(level(1), 7, 30_000, at(30_001)));
        assert!(retries.charge(level(2), 3, 60_000, at(30_001)));
        // Two reads an input into level 1, one into level 2.
        assert_eq!(retries.reads(), (7 + 7) * 2 + 3);
    }

    /// A merge shows in the store's reads however few inputs it read to their end, and a boot's
    /// whole read of a level's newest file alone is no merge.
    #[test]
    fn a_merge_shows_by_its_damaged_input_read_whole() {
        let key = |n| key(0, n, n);
        let pending = [key(1), key(2), key(3)];
        let reads = |whole: &[FileKey], opened: &[FileKey]| crate::store::Reads {
            whole: whole.iter().copied().collect(),
            opened: opened.iter().copied().collect(),
        };
        // A merge that stopped at the damaged oldest input, the others not read to their end.
        assert!(merged(&pending, &[key(1)], &reads(&[key(1)], &[key(1)])));
        // The damaged newest input read whole beside another input, as a merge opens them.
        assert!(merged(
            &pending,
            &[key(3)],
            &reads(&[key(3)], &[key(2), key(3)])
        ));
        // A boot's whole read of the damaged newest file alone, or of an undamaged file.
        assert!(!merged(&pending, &[key(3)], &reads(&[key(3)], &[key(3)])));
        assert!(!merged(
            &pending,
            &[key(1)],
            &reads(&[key(2)], &[key(1), key(2)])
        ));
        // A damaged file that is no input.
        assert!(!merged(
            &pending,
            &[key(4)],
            &reads(&[key(4)], &[key(4), key(1)])
        ));
    }

    /// A failed merge found the one damaged input it read whole; of two read whole it found one
    /// the record cannot name, and one it never read it did not find.
    #[test]
    fn a_failed_merge_found_the_only_damaged_input_it_read_whole() {
        let key = |n| key(0, n, n);
        let pending = [key(1), key(2), key(3)];
        let reads = |whole: &[FileKey]| crate::store::Reads {
            whole: whole.iter().copied().collect(),
            opened: whole.iter().copied().collect(),
        };
        let both = [key(1), key(2)];
        assert_eq!(
            found(&pending, &both, &reads(&[key(1), key(3)])),
            Some(key(1))
        );
        assert_eq!(found(&pending, &both, &reads(&[key(1), key(2)])), None);
        assert_eq!(found(&pending, &both, &reads(&[key(3)])), None);
    }

    /// A merge into level 2 or above reads each input once, as Go's does: a retry that read
    /// every input twice, checking it before the merge, overruns the charge.
    #[test]
    fn a_retry_above_level_one_is_charged_one_read_an_input() {
        let mut retries = CorruptRetries::default();
        assert!(retries.charge(
            Level::new(2).unwrap(),
            5,
            300_000,
            Timestamp::from_unix_millis(0)
        ));
        let spent = Spent {
            degraded_retries: 1,
            corrupt_reads: retries.reads(),
            ..Spent::default()
        };
        let allowed = READS_PER_BOOT + READS_PER_DEGRADED_RETRY + 5;
        let at = |reads| RecorderCounts {
            reads,
            ..RecorderCounts::default()
        };
        let lost = BTreeSet::new();
        assert_eq!(
            check(&[], at(allowed), spent, &lost, &BTreeSet::new(), &[]),
            Ok(())
        );
        assert!(check(&[], at(allowed + 5), spent, &lost, &BTreeSet::new(), &[]).is_err());
    }

    /// Go runs each level's compaction at once when a process starts, so a new process's first
    /// retry is charged even inside the interval of the last one; its second is not.
    #[test]
    fn a_new_process_has_its_first_retry_charged() {
        let level = Level::new(1).unwrap();
        let at = Timestamp::from_unix_millis;
        let mut retries = CorruptRetries::default();
        assert!(retries.charge(level, 7, 30_000, at(0)));
        assert!(!retries.charge(level, 7, 30_000, at(5_000)));
        retries.process_started();
        assert!(retries.charge(level, 7, 30_000, at(6_000)));
        assert!(!retries.charge(level, 7, 30_000, at(7_000)));
    }

    /// Two hours of retries at a correct engine's 300 s cap, then an engine that forgot its wait
    /// and retries every second for 200 ticks: the slow spell banks nothing, so the burst is
    /// charged only Go's one retry an interval, and its reads overrun the budget.
    #[test]
    fn a_burst_after_a_long_slow_spell_is_not_paid_for_by_it() {
        let level = Level::new(1).unwrap();
        let at = Timestamp::from_unix_millis;
        let mut retries = CorruptRetries::default();
        let slow = (0..24_i64).filter(|n| retries.charge(level, 7, 30_000, at(n * 300_000)));
        assert_eq!(slow.count(), 24);
        let start = 23 * 300_000;
        let burst = (1..=200_i64)
            .filter(|n| retries.charge(level, 7, 30_000, at(start + n * 1_000)))
            .count();
        // Go's own rate over the burst's 200 s: one charge each 30 s interval.
        assert!(burst <= 200 / 30 + 1, "{burst} of the burst charged");
        let degraded_retries = 24 + 200;
        let spent = Spent {
            degraded_retries,
            corrupt_reads: retries.reads(),
            ..Spent::default()
        };
        let reads = degraded_retries * 7;
        let counts = RecorderCounts {
            reads,
            ..RecorderCounts::default()
        };
        assert!(check(&[], counts, spent, &BTreeSet::new(), &BTreeSet::new(), &[]).is_err());
    }

    /// A second read the store was refused, or that gave other bytes, fails the commit that asked
    /// for it, and the engine commits the file again: a staging fault in a re-read costs a commit
    /// like a fault on the replica does. Commits within what they allow pass; one more fails.
    #[test]
    fn a_commit_failed_by_a_refused_second_read_is_charged_to_it() {
        let events = [put(key(0, 1, 1), 100)];
        let (refused, differing) = (3, 2);
        let lost = BTreeSet::new();
        let at = |commits| RecorderCounts {
            commits,
            rereads_refused: refused,
            rereads_differing: differing,
            ..RecorderCounts::default()
        };
        let allowed = 2 + refused + differing;
        assert_eq!(
            check(
                &events,
                at(allowed),
                Spent::default(),
                &lost,
                &BTreeSet::new(),
                &[]
            ),
            Ok(())
        );
        assert!(
            check(
                &events,
                at(allowed + 1),
                Spent::default(),
                &lost,
                &BTreeSet::new(),
                &[]
            )
            .is_err()
        );
    }
}
