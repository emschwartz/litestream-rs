//! Reachability: how often runs reached each state the generator and the
//! oracle exist to exercise.
//!
//! A random history passes or fails, and a pass says nothing about what it
//! did: a fault kind the generator never draws, a refusal the oracle never
//! judges and a compaction level never reached all pass. Each run counts
//! what it reached under a short name (`fault.remote.Delete.Error`,
//! `asof.inside`, `put.level.3`), and `just sim-tally` sums the counts over
//! many seeds, so a zero shows a state nothing reaches.
//!
//! A key nothing bumps never appears in the map, so [`REQUIRED`] and
//! [`UNREQUIRED`] name the keys that must be printed even at zero. The required
//! ones are asserted: `tests/sim/tally.rs` fails when the fixed seed set
//! (seeds 1 to 128; `tests/sim/fixed_seeds.rs` judges 1 to 64 of them on `MemStore`) leaves
//! one at zero, so a generator change that stops reaching a state the oracle
//! or the planted-bug ledger depends on is a red test, not a missing line.

use std::collections::BTreeMap;

/// States the fixed seed set must reach, each with the check that needs it.
pub const REQUIRED: &[&str] = &[
    // The oracle's own judgments: a check that never runs passes vacuously.
    "check.runs",            // any restore was judged at all
    "check.txid.restored",   // RestoreMismatch, per transaction
    "check.txid.inside",     // a target inside a compacted file (ledger: inside-file-sole-base)
    "check.txid.below_base", // refusals below the retention base (RestoreRefused, WrongAnswer)
    "check.latest",          // LatestLostAck
    "check.asof.planned",    // AsOfTooNew, NotLatest (ledger: asof-straddle)
    "check.asof.inside",     // as-of inside a file's range (ledger: asof-straddle)
    "check.asof.refused",    // as-of refusals the planner's contract judges
    "check.stamps",          // WrongCreatedAt (ledger: time-provenance)
    "check.deletes",         // RetentionTooEager
    // RetentionCutsRestores (ledger: compacted-file-deleted-early)
    "check.deletes.compacted",
    // KeySentWithOtherPages: the keys the law holds (a put of them was answered with a failure
    // that may still land), apart from the level-0 keys a later process or an outside deletion
    // of staging excused (judge.sent_again.level_zero_resent, below).
    "judge.sent_again.judged",
    // KeyRewritten: repeat puts of a key compared, apart from the excused keys
    // (check.write_once.excused, below).
    "check.write_once.judged",
    // Every chain the contract allows, restored alone (docs/decisions/D332.md): chains that
    // ran, files they held, and replicas that offered a choice (PathDependent).
    "check.paths.chains",
    // Chains left unjudged by an outside deletion of staging are counted apart, never here.
    "check.paths.files",
    "check.paths.choice",
    // Crashes: power loss is the only source of rewinds, torn staged files and kept unsynced
    // frames, the shapes the boot rules and the needless-snapshot map exist for.
    "crash.Process",
    "crash.Power",
    "power.kept_unsynced_wal",
    "power.kept_cut_frame",
    // A process that started while the store was down and staged from local state before it
    // booted: the course whose files the boot settles (ledger: local-course-*).
    "boot.local_course",
    // Every snapshot cause the needless-snapshot check maps to its forcings; a cause no run
    // reaches is a row of that map nothing tests. OperatorRequested has no event of its own and
    // is counted when staged (`snapshot.staged.*`).
    "snapshot.FirstSync",
    "snapshot.BehindRemote",
    "snapshot.NewestStagedFileUnreadable",
    "snapshot.WalMissing",
    "snapshot.GenerationChanged",
    "snapshot.PrevFrameMismatch",
    "snapshot.LastPageMismatch",
    "snapshot.AheadOfReplica",
    // An operator's snapshot is judged when staged, and every staged file given up is judged
    // by the lost-restore-point check.
    "snapshot.staged.OperatorRequested",
    "lost_restore_points.counted",
    // Another writer: OtherWriterMissed (ledger: maintenance-another-writer).
    "remote.second_writer",
    "stop.OtherWriter",
    // The Go-shaped writer (crate::go_writer) and the range its files taint (crate::taint):
    // it puts over ids this engine wrote, at another length and at the same one, and merges
    // both writers' files; restores inside the range are sound, refused or wrong, and outside
    // it judged at full strictness. A night with no wrong restore cannot express issue #346.
    "second_writer.overwrote_own_id",
    "second_writer.same_size_unseen",
    "second_writer.compacted_mixed",
    "second_writer.tainted.sound",
    "second_writer.tainted.refused",
    "second_writer.tainted.wrong",
    "second_writer.clean_judged",
    // Compaction levels and retention deletes the planner and the retention oracle judge;
    // level 9 is the snapshot level.
    "put.level.1",
    "put.level.2",
    "put.level.3",
    "put.level.9",
    "delete.calls",
    // A compaction with more than one file to take, where one that takes only the newest
    // leaves a hole (LevelHole; ledger: short-pass-plans-past-a-hole).
    "levels.Joins",
    // Retried faults the ledger's fixes handle: a staged file read again before it is
    // deleted (delete-on-one-failed-read-boot), an upload whose outcome is unknown
    // (relist-after-failed-drop, relist-acknowledged-mark), the WAL moving under a read
    // (sim-read-lock-retake).
    "retrying.StagedLost",
    "retrying.UploadAmbiguous",
    "retrying.WalMoved",
    "fault.remote.Upload.ErrorAfterPublish",
    // WAL damage the oracle adopts as the database's new truth, one key per drawn shape
    // (RewriteSameLength is not drawn; see `generate.rs`).
    "wal.TearHeader",
    "wal.TruncateAtFrame",
    "wal.RegrowSameSalts",
    "wal.RegrowWithoutCommitMarks",
    "wal.FlipLastFrameBit",
    // Persistent faults: a corrupt WAL, and a page size change (ledger: page-size-after-vacuum).
    "degraded.WalCorrupt",
    "degraded.PageSizeChanged",
    "commit.shrinks", // a database that loses pages: the restore truncates
    "event.Clamped",  // a clock that went back (ledger: time-provenance)
    // Staging on the real directory store over the in-memory filesystem, and a power loss there.
    "staging_fs.runs",
    "staging_fs.power_loss",
    // A staged file sent a slice a tick: the bound on slices sent in a row while a commit
    // waits is judged (ledger: slices-starve-the-wal-step), and a commit, a fault and the end
    // of the process each land between two slices (ledger: failed-slice-carries-on).
    "event.Sending",
    "send.turns.judged",
    "send.commit_between_slices",
    "send.then_a_fault",
    "send.then_the_process_ended",
    // A level with sources compacts them once the clock has passed every window, judged at the
    // end of a run (docs/decisions/D705.md; ledger: compaction-closes-every-later-window-sim).
    "later_windows.judged",
    // Gray weather (docs/decisions/D276.md): a replica call that hung until the client's
    // timeout, an endpoint that hung every upload long enough for health to be judged
    // (ledger: retry-waits-from-tick-start), a slow staging disk, a pause inside a tick
    // past a day, and a request from the latency tail ten times its price.
    "gray.hang.calls",
    "hold.hang.Upload.halted",
    "gray.slow_staging.ticks",
    "gray.pause.fired",
    "gray.pause.past_a_day",
    "gray.latency.tenfold",
    // Maintenance on a compressed ladder (docs/decisions/D326.md): the run's compactions, up to
    // level 3, and several retention passes happen inside the history, not behind a day's jump.
    "ladder.runs",
    "ladder.put.level.3",
    "ladder.delete_calls",
    "ladder.retention_lived",
    // A restore polled between ticks (docs/decisions/D330.md): restores that end, and some that
    // were planned again where a planned file was compacted or deleted away.
    "restore.during.completed",
    "restore.during.replanned",
    // The healthy tail judging commits on a store without conditional writes, where the engine
    // replaces and reports the cause as it goes on (a tail that ended on the report judged none).
    "liveness.judged.no_create_only",
    // The permanent-fault tail (docs/decisions/D331.md): conditions that never heal, each held
    // to its row of the table (store_down is drawn in too few of the fixed seeds, see below).
    "permanent.runs",
    "permanent.credentials_revoked.judged",
    "permanent.deletes_denied.judged",
    "permanent.deletes_denied.reported",
    "permanent.disk_full.judged",
    "permanent.readers_held.judged",
    "permanent.requests_fail.judged",
    "permanent.uploads_hang.judged",
];

/// States printed even at zero but not required of the fixed seed set, each
/// with the reason it is not: a key is required or it says why not. Each is a
/// listed generator gap.
pub const UNREQUIRED: &[(&str, &str)] = &[
    (
        "budget.corrupt_retry.charged",
        "maintenance ticks reporting RemoteCorrupt that the read budget charged a retry of the compaction over a damaged file (docs/decisions/D458.md); the scenario `remote_corrupt::each_retry_of_a_merge_over_a_damaged_input_is_charged_its_inputs` floors it",
    ),
    (
        "budget.corrupt_retry.uncharged",
        "maintenance ticks reporting RemoteCorrupt that the read budget charged nothing: no read that tick touched a key the store damaged, or the level's retries already reached Go's one an interval (docs/decisions/D458.md)",
    ),
    (
        "budget.corrupt_retry_inputs",
        "the read budget's charge for retries of a compaction over a file the store damaged behind a sound header and tail (docs/decisions/D458.md): needs a corrupt publish, which the random mix no longer draws (docs/decisions/D748.md); the scenario `remote_corrupt::each_retry_of_a_merge_over_a_damaged_input_is_charged_its_inputs` holds it",
    ),
    (
        "check.thinned",
        "checks that judged only the latest state and a few instants, once the run's restores had applied its budget of files (docs/decisions/D697.md): only the nightly's large profile has a budget, and few of its seeds spend it",
    ),
    (
        "check.past_budget",
        "checks that judged every restore point after that budget was spent, one in sixty-four (docs/decisions/D697.md)",
    ),
    (
        "check.txid.past_older",
        "restores past a key an outside deletion of staging let hold its older content: only histories with that deletion and a late put reach it (docs/decisions/D463.md)",
    ),
    (
        "check.late_put.unseen",
        "those of them that gave a database no commit made where no file on the path shows that the key was replaced (docs/decisions/D718.md), judged with the newer content put back, as rare; late_put::where_the_next_file_starts_a_wal_the_wrong_restore_is_counted_under_its_own_name holds it",
    ),
    (
        "check.late_put.refused",
        "restores refused over such a key because the file after it does not continue it (docs/decisions/D718.md): needs a lost staged file and a later landing; the other scenarios of late_put hold it",
    ),
    (
        "history.past_older",
        "the history judge's count of the same restores past such a key (docs/decisions/D463.md)",
    ),
    (
        "history.late_put.unseen",
        "the history judge's count of those wrong with nothing to show it (docs/decisions/D718.md)",
    ),
    (
        "history.late_put.refused",
        "the history judge's count of the refused ones (docs/decisions/D718.md)",
    ),
    (
        "check.late_put.first_file",
        "checks that met an earlier process's late put of the first file, alone on the replica at another page size than the files staged since (docs/decisions/D719.md): needs an empty replica, a lost staged file, a page-size change and the landing; run::tests::late_page_size holds it",
    ),
    (
        "check.late_put.under_newer",
        "checks that met that put after the next process published its own first file at the new size and went on (docs/decisions/D787.md): the same, and a store that takes any put or the newer file's deletion before the landing; late_put holds it",
    ),
    (
        "recovery_over_damage.judged",
        "a maintenance recovery after the store's record showed a level's merge failing over a damaged input, judged against that level's inputs (docs/decisions/D458.md): needs a corrupt publish, which the random mix no longer draws (docs/decisions/D748.md), and then a recovery; the scenario `remote_corrupt::an_idle_database_recovers_on_the_listing_that_shows_the_damage_covered` floors it",
    ),
    (
        "recovery_over_damage.skipped",
        "a maintenance recovery with no merge over a damaged input seen in this process, which the recovery judge has nothing to check against (docs/decisions/D458.md)",
    ),
    (
        "second_writer.tainted.wrong_unsignalled",
        "a wrong restore inside another writer's range before the engine owed its stop, or one it could never see (a same-length put, a file an earlier process put): counted, not failed (docs/decisions/D321.md)",
    ),
    (
        "tail.create_only_refusal_excused",
        "the healthy tail's process sent an upload a store without conditional writes refused: needs that store and a tail process that had not uploaded before (docs/decisions/D440.md); the scenario `create_only::the_first_refused_upload_of_the_tail_process_is_no_waste` holds it",
    ),
    (
        "tail.create_only_refusal_in_flight_excused",
        "a refused upload of the tail's process begun before the store answered that process's first create-only refusal: needs that store and two uploads in flight at its first answer (docs/decisions/D769.md); the scenario `create_only::an_upload_in_flight_at_the_first_refusal_is_refused_too_and_is_no_waste` holds it",
    ),
    (
        "later_windows.judged_behind",
        "runs whose end-of-run compaction check waited longer because the clock still read below its latest time (docs/decisions/D778.md): a drawn step back is at most a minute and the healthy tail before the check lasts over six; the scenario `wall_steps::a_wall_clock_set_back_pauses_compaction_and_snapshots` floors it",
    ),
    (
        "liveness.clean_attempt_create_only_refused",
        "an attempt with every request answered met its process's first create-only refusal, which the next attempt answers: needs a store without conditional writes and a permanent tail under failing requests whose process had not uploaded before (docs/decisions/D450.md); the scenario `permanent_tail::a_first_create_only_refusal_in_a_clean_attempt_is_no_livelock` holds it",
    ),
    (
        "liveness.clean_attempt_create_only_refused_in_flight",
        "an attempt with every request answered met the refusal of a level-0 file begun before the store answered its process's first, a merge output's (docs/decisions/D769.md): needs what `liveness.clean_attempt_create_only_refused` needs and a merge in flight beside the file; the unit test `run::tail::tests::a_clean_attempt_may_end_on_a_refusal_in_flight_at_the_first` holds the judge",
    ),
    (
        "second_writer.remote_corrupt_excused",
        "maintenance degraded on a merge input of the other writer's that it named: needs the other writer at the engine's own ids, responses that continue past another writer (the default ones stop there) and a shrink between the two writers' files (docs/decisions/D439.md), or a level-1 compaction of the other writer's that shrank below a page no later input rewrote (docs/decisions/D530.md); the scenarios `remote_corrupt::a_mixed_chain_whose_surviving_page_is_below_the_named_files_top_is_excused` and `remote_corrupt::a_merge_refusing_the_other_writers_level_one_compaction_is_excused` hold it",
    ),
    (
        "second_writer.remote_corrupt_judged",
        "maintenance degraded on a merge that named an input, judged for the mixed-chain excuse whatever the verdict (docs/decisions/D459.md); the floor the excused count is held to, in `remote_corrupt`'s scenarios",
    ),
    (
        "liveness.excused_by_taint",
        "a tail commit not timed because another writer's files stand at the tip unresolved, which a fresh process took for its own (docs/decisions/D322.md)",
    ),
    (
        "permanent.store_down.judged",
        "one of seven conditions in three swarm seeds of four: one of the 128 fixed seeds draws it with an engine that is healthy at the start of the phase; the soak requires it",
    ),
    (
        "restore.during.unstable",
        "a restore whose planned files vanish on three attempts in a row: none in 300 swarm seeds, since the engine's compactions delete a few files a pass; the planner's own tests hold the refusal",
    ),
    (
        "check.asof.fallback",
        "an as-of with no file at or before it; needs a dropped created-at, weight 0 in the mixes",
    ),
    (
        "check.paths.excused",
        "chains left unjudged because a file on them holds the older content of a level-0 key sent again while a put of it was in doubt (docs/decisions/D600.md); rare, and `oracle::tests::a_chain_is_excused_only_where_its_file_holds_the_older_content` holds it",
    ),
    (
        "outside_delete.in_doubt",
        "an outside deletion of the newest staged file while a put of it was in doubt (docs/decisions/D435.md); `late::a_put_landing_late_after_an_outside_staged_delete_is_excused` holds it, and a random run draws it rarely",
    ),
    (
        "outside_delete.nothing_in_flight",
        "an outside deletion of the newest staged file with no put of it in doubt, which leaves no key two contents",
    ),
    (
        "check.write_once.excused",
        "repeat puts with other bytes under a level-0 key sent again while a put of it was in doubt (docs/decisions/D600.md): it needs a put in doubt, then a drop, a lost staging directory or an outside deletion, then a reuse; `late::a_put_landing_late_after_an_outside_staged_delete_is_excused` holds it, and a random run draws it rarely",
    ),
    (
        "judge.sent_again.level_zero_resent",
        "a level-0 key a later process, or the same one after an outside deletion of staging, sent again with other pages while an earlier put of it was in doubt, the accepted limit of docs/decisions/D435.md and D600.md; `late::a_put_landing_late_after_an_outside_staged_delete_is_excused` holds it, and a random run draws it rarely",
    ),
    (
        "judge.torn_replace.judged",
        "a level-0 replace with other bytes of a key whose staged file an outside hand deleted while the replica held it, judged for the accepted limit of docs/decisions/D604.md whatever the verdict; `torn_tail::a_torn_tail_over_an_outside_staged_delete_is_replaced_and_excused` holds it, and a random run draws it rarely",
    ),
    (
        "judge.torn_replace.outside_staged_delete",
        "a local course's file put over a whole replica object that reads showed torn, after an outside deletion set staging behind the replica: the accepted limit of docs/decisions/D604.md; `torn_tail::a_torn_tail_over_an_outside_staged_delete_is_replaced_and_excused` holds it, and a random run draws it rarely",
    ),
    (
        "tail.first_commit_waits_announced",
        "a tail whose first commit begins inside a retry wait the sync or upload task announced before the tail (docs/decisions/D461.md): it needs a fault that fires in the final drain or idle with a long backoff; `liveness::a_tail_commit_waits_out_a_retry_wait_announced_before_the_tail` holds it",
    ),
    (
        "history.judged.level_zero_resent",
        "a late put landing over a level-0 key sent again while a put of it was in doubt, judged for the excuse of docs/decisions/D460.md and D600.md whatever the verdict; `late::a_late_put_over_a_reused_key_after_an_outside_staged_delete_takes_latest_back` holds it",
    ),
    (
        "history.excused.level_zero_resent",
        "a level-0 put in doubt landing over the other content sent since under its key (docs/decisions/D460.md, D600.md): it needs the doubt, a reuse and then the landing; `late::a_late_put_over_a_reused_key_after_an_outside_staged_delete_takes_latest_back` holds it, and a random run draws it rarely",
    ),
    (
        "judge.sent_again.merged",
        "a key above level 0 sent again with other pages after a put of it was in doubt: it needs a merge whose answer was lost and a later merge of the same range; `late::a_merge_sent_again_over_inputs_another_hand_replaced_is_excused` holds it",
    ),
    (
        "judge.sent_again.foreign_input",
        "a merge sent again whose inputs another hand changed between the sends (docs/decisions/D445.md, docs/decisions/D448.md): it needs the other writer and a lost answer; `late::a_merge_sent_again_over_inputs_another_hand_replaced_is_excused` and the two scenarios D448 names hold it, and a random run draws it rarely",
    ),
    (
        "check.lost",
        "acknowledged transactions the replica legitimately lost: only a lying disk, a bucket rollback or a late delete of a file written again loses one, and the boot no longer deletes staged files the WAL cannot vouch for",
    ),
    (
        "check.deletes.at_send",
        "merged files whose late delete passes only because it is judged as of its send (docs/decisions/D784.md); as rare as `late_delete.took_a_file_under_one`, and `run::tests::late::a_late_retention_delete_is_judged_by_the_snapshot_that_stood_when_it_was_sent` holds it",
    ),
    (
        "late_delete.took_a_rewritten_key",
        "a delete landing late on a key the store had reported wrong and the engine wrote again (docs/decisions/D446.md); it needs four coincidences, and `late::a_late_delete_of_a_snapshot_written_again_loses_it_and_restores_refuse` holds it",
    ),
    (
        "late_delete.took_a_file_under_one",
        "a second late delete taking a file the lost copy covered (docs/decisions/D784.md); rarer still, and `run::tests::late::a_late_retention_delete_after_a_rewritten_snapshot_was_lost_is_judged_by_the_same_loss` holds it",
    ),
    (
        "check.damaged",
        "a restore stopped by a file a corrupt publish damaged; rare in 128 seeds",
    ),
    (
        "snapshot.LocalRewound",
        "the WAL is synced before staging, so only a disk that lies about that sync rewinds below it",
    ),
    (
        "levels.LostOutside",
        "a level's file taken from the replica from outside, then the level extended past it: only a bucket rollback takes one, and the mixes never draw it",
    ),
    (
        "staged.Dropped",
        "a staged file gone whole after a power loss; rare",
    ),
    (
        "staged.Torn",
        "a torn newest staged file at boot: seeds 1..64 never tear one, 3 of seeds 1..400 do",
    ),
    (
        "reread.given",
        "a store reading back a staged file it was handed: only the S3 store does, and the fixed seed set runs on MemStore (tests/sim/remote_s3.rs asserts it for its seeds)",
    ),
    (
        "reread.refused",
        "a second read the source refused: needs the S3 store and a staged file changed or a staging read failed between its two reads (tests/sim/sliced.rs)",
    ),
    (
        "reread.refused.reported",
        "a refused second read the engine reported as the staged file's or the staging directory's (tests/sim/sliced.rs)",
    ),
    (
        "reread.refused.beside_a_replica_fault",
        "a refused second read in a tick where a fault of the replica's fired too, so the report may be either's; never drawn together in a short history",
    ),
    (
        "parts.landed",
        "a part of a multipart upload answered: only the S3 store sends parts, and the fixed seed set runs on MemStore (tests/sim/parts.rs asserts this and the six below, for its seeds or in a scenario)",
    ),
    (
        "parts.landed.out_of_order",
        "a part answered while one started before it was still started",
    ),
    (
        "parts.landed.faulted",
        "a part whose request met a provider fault while others were started",
    ),
    (
        "parts.full",
        "an upload asked about its parts with every lane taken and a whole part waiting",
    ),
    (
        "parts.tick_waited",
        "a tick that ended with the send waiting for a part and nothing due at once",
    ),
    (
        "parts.at_exit.landed",
        "a part started by a process that ended, whose request reached the bucket all the same",
    ),
    (
        "parts.at_exit.lost",
        "a part started by a process that ended, whose request was never sent",
    ),
    (
        "staging_fs.undone_entries",
        "on the directory store: a power loss that undid a directory entry no sync covered",
    ),
    (
        "staging_fs.changed_files",
        "on the directory store: a power loss that changed a file's bytes or mtime",
    ),
];

/// Counts of the states one run, or many summed, reached.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reach(BTreeMap<String, u64>);

impl Reach {
    /// Counts `key` once.
    pub fn bump(&mut self, key: impl Into<String>) {
        self.add(key, 1);
    }

    /// Counts `key` `n` times.
    pub fn add(&mut self, key: impl Into<String>, n: u64) {
        let slot = self.0.entry(key.into()).or_insert(0);
        *slot = slot.saturating_add(n);
    }

    /// Adds every count of `other`.
    pub fn merge(&mut self, other: &Self) {
        for (key, n) in &other.0 {
            self.add(key.clone(), *n);
        }
    }

    /// How often `key` was reached.
    #[must_use]
    pub fn get(&self, key: &str) -> u64 {
        self.0.get(key).copied().unwrap_or(0)
    }

    /// Every count, by name.
    pub fn iter(&self) -> impl Iterator<Item = (&str, u64)> {
        self.0.iter().map(|(key, n)| (key.as_str(), *n))
    }

    /// Every count, by name, with each [`REQUIRED`] and [`UNREQUIRED`] key
    /// present: a state nothing reached prints as a zero, not as a missing line.
    #[must_use]
    pub fn listing(&self) -> Vec<(String, u64)> {
        let mut all = self.0.clone();
        for key in REQUIRED.iter().chain(UNREQUIRED.iter().map(|(key, _)| key)) {
            all.entry((*key).to_owned()).or_insert(0);
        }
        all.into_iter().collect()
    }

    /// The [`REQUIRED`] keys this reach left at zero.
    #[must_use]
    pub fn missing(&self) -> Vec<&'static str> {
        REQUIRED
            .iter()
            .copied()
            .filter(|key| self.get(key) == 0)
            .collect()
    }
}

/// The name of an enum value's variant: its debug text up to the first
/// character that cannot be part of a name.
#[must_use]
pub fn variant(value: &impl std::fmt::Debug) -> String {
    format!("{value:?}")
        .chars()
        .take_while(char::is_ascii_alphanumeric)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_sum_and_merge() {
        let mut one = Reach::default();
        one.bump("a");
        one.add("b", 2);
        let mut two = Reach::default();
        two.bump("a");
        two.merge(&one);
        assert_eq!((two.get("a"), two.get("b"), two.get("c")), (2, 2, 0));
    }

    #[test]
    fn a_required_key_left_at_zero_is_missing_and_listed() {
        let mut reach = Reach::default();
        for key in REQUIRED.iter().skip(1) {
            reach.bump(*key);
        }
        assert_eq!(reach.missing(), REQUIRED.get(..1).unwrap_or_default());
        let listing = reach.listing();
        for key in REQUIRED.iter().chain(UNREQUIRED.iter().map(|(key, _)| key)) {
            assert!(
                listing.iter().any(|(name, _)| name == key),
                "{key} is not listed"
            );
        }
    }

    #[test]
    fn no_key_is_both_required_and_unrequired() {
        let mut all: Vec<&str> = REQUIRED
            .iter()
            .copied()
            .chain(UNREQUIRED.iter().map(|(key, _)| *key))
            .collect();
        let before = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), before);
    }

    #[test]
    fn a_variant_is_named_without_its_fields() {
        assert_eq!(variant(&Some(3)), "Some");
        assert_eq!(variant(&lsr_core::StoreOp::Delete), "Delete");
    }
}
