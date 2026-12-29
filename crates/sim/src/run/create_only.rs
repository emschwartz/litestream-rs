//! The runner's side of a replica store without conditional writes (`docs/decisions.md` D79):
//! the world fact, and the judge that no level-0 file is replaced on such a store before the
//! engine reports it.
//!
//! On a store that refuses create-only writes, the engine's uploads replace, as Go's do, and
//! nothing refuses another writer's file under the same key. D79 makes that loud: the upload task
//! stands degraded at `ConditionalWritesUnsupported` (or the engine stops). The judge holds the
//! engine to it: every level-0 replace the replica takes in such a world must find the upload task
//! degraded, or the engine stopped. A task holds one degraded cause, so while another fault holds
//! it (revoked credentials, say) health names that one, and the store's cause shows again at the
//! task's next success; what may never happen is a replace while health calls uploads healthy.
//!
//! It also keeps, for every request held to land late, what the runner saw when it was sent:
//! the process, its report, and the replica's files. A late compaction output is judged against
//! those files, the replica its process planned from. A dead process's late level-0 upload that
//! lands after a boot without staged copies excuses the running process's stop for another
//! writer (`docs/decisions/D399.md`, D407); one that lands at the id the running engine uploads
//! next excuses it once, with a restart (`Runner::own_late_stop`, `docs/decisions/D491.md`). A
//! late delete that takes a key the engine
//! distrusted and wrote again since it was sent is the loss `docs/decisions/D388.md` accepts:
//! the key's transactions no other file covers are lost, as after a rollback
//! (`docs/decisions/D446.md`). So is one that a second late delete, sent while the good copy was
//! there, takes from under it (`docs/decisions/D784.md`).

use lsr_core::{DegradedCause, FileInfo, FileKey, Level, StopCause, Task, WriteMode};

use super::{Runner, Step};
use crate::oracle::Violation;
use crate::oracle::bug_fault;
use crate::sqlite::CrashKind;
use crate::store::{KeyCall, RecorderEvent, Saw, SentAgain, is_uploaded_tx, staged_key_of};

/// One request kept to land late, as the runner saw it when it was sent.
#[derive(Clone, Debug)]
pub(super) struct LateSent {
    /// Whether the process that sent it had reported the upload task degraded.
    reported: bool,
    /// The replica recorder's length before the tick that sent it.
    before: usize,
    /// The replica recorder's length after that tick.
    events: usize,
    /// The latest time the engine had been told by then.
    told: lsr_ltx::Timestamp,
    /// The files the replica held then: what the process planned from.
    files: Vec<FileInfo>,
    /// The keys the engine distrusted then: only those can a late delete take as the loss
    /// `docs/decisions/D388.md` accepts.
    distrusted: Vec<FileKey>,
    /// The process that sent it ([`Runner::processes`]).
    process: u32,
    /// How many staged copies had been lost to an outside hand or damage then
    /// ([`Runner::copies_lost`]).
    copies_lost: usize,
}

/// A level-0 object a request of an earlier process put when it landed late
/// ([`Runner::own_late_stop`]).
#[derive(Clone, Copy, Debug)]
pub(super) struct OwnLate {
    key: FileKey,
    /// The bytes it put there.
    digest: u64,
    /// Whether a staged copy under the key was taken by an outside hand or damaged on disk between
    /// the send and the landing (`docs/decisions/D685.md`, D690.md).
    copies_lost: bool,
}

/// A level-0 object a late request put after a process booted without staged copies of what its
/// sender put ([`Runner::staging_lost_at`]), so that process's listing did not show it
/// ([`Runner::late_first_file`]).
#[derive(Clone, Copy, Debug)]
pub(super) struct LateUnseen {
    pub(super) key: FileKey,
    /// The bytes it put there.
    digest: u64,
    stager: Stager,
}

/// Which staged copies of the key were staged without knowledge of the object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stager {
    /// Any: the process it landed under still runs.
    Running,
    /// The one with this digest, which a process left that ended since. A later process lists the
    /// object as it boots, so nothing it stages is excused.
    Ended(u64),
}

impl LateSent {
    /// The replica events and files to judge `put`, which this request landed, against: those
    /// of when it was sent, with the file as the replica holds it now in place of any copy
    /// then. A file no longer held is left out, so the judges skip it as they skip any file
    /// the replica no longer holds.
    pub(super) fn as_planned<'a>(
        &self,
        events: &'a [RecorderEvent],
        held: &[FileInfo],
        put: &RecorderEvent,
    ) -> (&'a [RecorderEvent], Vec<FileInfo>) {
        let RecorderEvent::Put { key, .. } = put else {
            return (events, self.files.clone());
        };
        let mut files: Vec<FileInfo> = self
            .files
            .iter()
            .filter(|file| file.key != *key)
            .cloned()
            .collect();
        files.extend(held.iter().filter(|file| file.key == *key).cloned());
        (events.get(..self.events).unwrap_or(events), files)
    }
}

/// What the excuses of keys sent again with other pages came to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Excused {
    /// Level-0 keys a later process, or an outside deletion of staging, gave other content
    /// while a put of them may still land ([`World::resent_keys`], `docs/decisions/D600.md`).
    level_zero: u64,
    /// Keys above level 0 whose inputs another hand changed between the sends
    /// (`docs/decisions/D445.md`).
    foreign_input: u64,
}

/// Settles keys sent again with other pages: each is a violation unless it is a level-0 key of
/// `resent` ([`World::resent_keys`]: an earlier process's put of it may still land, or an
/// outside hand deleted its staged file) that has not been sent a third content (`crowded`: the
/// excuse is for two); or (`merged` given) a key above level 0 whose two sends
/// read inputs that differ, and only by keys another hand changed between them
/// ([`inputs_replaced`]), on any store: the other writer replaces whatever the store's
/// conditions (`docs/decisions/D448.md`). Returns how many each excused.
fn excuse_sent_again(
    sent: &[FileKey],
    resent: &[FileKey],
    crowded: &[FileKey],
    merged: Option<Merged<'_>>,
) -> Result<Excused, Violation> {
    let mut excused = Excused::default();
    let mut used = vec![false; merged.map_or(0, |(again, _)| again.len())];
    for key in sent {
        if is_uploaded_tx(*key) && resent.contains(key) && !crowded.contains(key) {
            excused.level_zero = excused.level_zero.saturating_add(1);
            continue;
        }
        let foreign = merged.is_some_and(|(again, foreign)| {
            let next = again
                .iter()
                .zip(used.iter_mut())
                .find(|(sent, used)| sent.key == *key && !**used);
            next.is_some_and(|(sent, used)| {
                *used = true;
                inputs_replaced(sent, foreign)
            })
        });
        if is_uploaded_tx(*key) || !foreign {
            return Err(Violation::KeySentWithOtherPages {
                key: key.to_string(),
            });
        }
        excused.foreign_input = excused.foreign_input.saturating_add(1);
    }
    Ok(excused)
}

/// The keys above level 0 sent again with their inputs at both sends, and the keys another hand
/// changed at the store ([`World::foreign`]).
type Merged<'a> = (&'a [SentAgain], &'a [(usize, FileKey)]);

/// Whether the two sends of `again` read inputs that differ, and only by keys another hand
/// changed at the store between them (`foreign`, [`World::foreign`]), and each send's pages
/// are a merge of its inputs as the store held them (of all of them, or of a chain covering the
/// key, as the engine merges): a merge of other inputs is other pages, and no condition could
/// have kept those inputs as they were. The first send's inputs are those of when it began,
/// since a merge reads them over the ticks it slices, and a touch at that same place in the
/// recorder counts (`docs/decisions/D448.md`). Equal inputs, one changed key no other hand
/// touched in that window, or a send that is no merge of what the store held (a stale or short
/// input list, a snapshot read from a database that is not the chain), excuse nothing.
fn inputs_replaced(again: &SentAgain, foreign: &[(usize, FileKey)]) -> bool {
    let (first, second) = (&again.first, &again.again);
    let mut changed = first
        .inputs
        .keys()
        .chain(second.inputs.keys())
        .filter(|key| first.inputs.get(key) != second.inputs.get(key))
        .peekable();
    first.merges_to(again.first_pages)
        && second.merges_to(again.pages)
        && changed.peek().is_some()
        && changed.all(|key| {
            foreign
                .iter()
                .any(|(at, touched)| touched == key && *at >= first.at && *at <= second.at)
        })
}

/// A level-0 staged file an outside hand deleted while the replica held
/// this engine's own put of its key, as the simulator saw it then, below the engine.
#[derive(Clone, Copy, Debug)]
pub(super) struct StagedGone {
    key: FileKey,
    /// The digest of the replica's object under the key at the deletion: this engine's put.
    held: u64,
    /// The replica recorder's length at the deletion.
    events: usize,
    /// The staging recorder's length at the deletion.
    staged: usize,
    /// How many replica calls the fault layer had kept at the deletion
    /// ([`crate::store::FaultHandle::seen`]).
    seen: usize,
    /// Whether a running engine's stop over the key was excused ([`Runner::course_stop`]).
    pub(super) stop_excused: bool,
}

impl Runner {
    /// Notes each of `keys`, staged files an outside hand just deleted, whose
    /// key the replica holds as this engine put it: the bytes of the engine's last put of the key
    /// (the replica recorder sees only the engine's puts), with no put of another writer's since.
    pub(super) fn note_staged_gone(&mut self, keys: &[FileKey]) {
        let landed = self.w.remote_raw.landed();
        let events = self.w.remote_recorder.events();
        let staged = self.w.staging_recorder.events().len();
        let seen = self.w.remote_faults.seen().len();
        for key in keys.iter().filter(|key| key.level() == Level::ZERO) {
            let remote_key = if *key
                == FileKey::new(Level::ZERO, lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN))
                && landed(key).is_none()
            {
                FileKey::new(
                    Level::SNAPSHOT,
                    lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN),
                )
            } else {
                *key
            };
            let Some(held) = landed(&remote_key) else {
                continue;
            };
            let last_put = events
                .iter()
                .enumerate()
                .rev()
                .find_map(|(at, event)| match event {
                    RecorderEvent::Put {
                        key: put, digest, ..
                    } if *put == remote_key => Some((at, *digest)),
                    RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
                });
            let own = last_put.is_some_and(|(at, digest)| {
                digest == held
                    && !self.w.go.holds(&remote_key, held)
                    && !self
                        .w
                        .foreign
                        .iter()
                        .any(|(len, foreign)| *foreign == remote_key && *len > at)
            });
            if own {
                self.staged_gone.push(StagedGone {
                    key: remote_key,
                    held,
                    events: events.len(),
                    staged,
                    seen,
                    stop_excused: false,
                });
            }
        }
    }

    /// The accepted limit of docs/decisions/D604.md, judged from the simulator's own record. A
    /// staging folder an outside hand set behind the replica, a local course that stages the
    /// ids again from other commits, and a replica object at one of them that the engine's
    /// reads showed torn: the boot takes the object for its own torn upload and puts the
    /// course's file over it, so the id holds two contents. A level-0 replace with other bytes
    /// is excused ([`World::torn_replaced`](crate::world::World)) only when, below the engine:
    /// - an outside deletion took the staged file under the key while the replica held this
    ///   engine's own put of it ([`Runner::note_staged_gone`]); a file the engine deleted itself
    ///   counts for nothing, since no local course begins below what it deleted
    ///   (docs/decisions/D643.md);
    /// - the replace is the first event at the key since (no put, delete or other writer's put
    ///   between), so it went over those bytes, and the store dealt the key no damage;
    /// - the replace is this engine's (the replica recorder sees no other writer's puts) and its
    ///   bytes are a file staged under the key since the deletion;
    /// - the replace answers an upload begun after the deletion, and the last two calls on the
    ///   key before that upload began are reads that returned flipped bytes, made by the process
    ///   that began it ([`torn_twice_before`], docs/decisions/D623.md).
    ///
    /// A key whose deletion already left a put of it in doubt ([`World::staged_deleted`],
    /// docs/decisions/D435.md) is judged the same way: when that put had landed before the
    /// deletion, the replace is this history too, and a restore across it needs the record
    /// (docs/decisions/D698.md).
    ///
    /// Every other replace stays for the laws on one id and one key to fail, and a key is
    /// excused for one replace only, so a third content fails too.
    ///
    /// [`World::staged_deleted`]: crate::world::World
    pub(super) fn judge_torn_replaced(&mut self) {
        let events = self.w.remote_recorder.events();
        let from = self.torn_replaced_seen.min(events.len());
        self.torn_replaced_seen = events.len();
        let seen = self.w.remote_faults.seen();
        let damaged = self.w.remote_faults.dealt();
        let staging = self.w.staging_recorder.events();
        for (at, event) in events.iter().enumerate().skip(from) {
            let RecorderEvent::Put {
                key,
                mode: WriteMode::Replace,
                digest,
                ..
            } = event
            else {
                continue;
            };
            let Some(gone) = self
                .staged_gone
                .iter()
                .rev()
                .find(|gone| gone.key == *key && gone.events <= at)
                .copied()
            else {
                continue;
            };
            if *digest == gone.held {
                continue;
            }
            self.report.reach.bump("judge.torn_replace.judged");
            let first = !events
                .get(gone.events..at)
                .unwrap_or_default()
                .iter()
                .any(|event| match event {
                    RecorderEvent::Put { key: put, .. } => put == key,
                    RecorderEvent::Delete { keys, .. } => keys.contains(key),
                })
                && !self
                    .w
                    .foreign
                    .iter()
                    .any(|(len, foreign)| foreign == key && *len >= gone.events);
            let staged_key = crate::store::staged_key_of(*key);
            let since = staging.get(gone.staged..).unwrap_or_default();
            let staged = since.iter().any(|event| {
                matches!(event, RecorderEvent::Put { key: put, digest: d, .. }
                    if *put == staged_key && d == digest)
            });
            let lied = torn_twice_before(&seen, gone.seen, *key, at);
            let excused = first
                && staged
                && lied
                && !damaged.contains(key)
                && !self.w.torn_replaced.contains(key);
            if excused {
                self.w.torn_replaced.push(*key);
                self.report
                    .reach
                    .bump("judge.torn_replace.outside_staged_delete");
            }
        }
    }

    /// From now on the replica's store refuses every create-only commit; the engine's stop on it
    /// is legitimate.
    pub(super) fn refuse_create_only(&mut self) {
        self.w.remote_raw.refuse_create_only();
        self.w.no_create_only = true;
        self.expect(DegradedCause::ConditionalWritesUnsupported);
        self.report.reach.bump("remote.no_create_only");
    }

    /// Every level-0 replace the replica took since the last call, on a store without
    /// conditional writes, came with the upload task degraded.
    pub(super) fn judge_unguarded(&mut self) -> Result<(), Violation> {
        let events = self.w.remote_recorder.events();
        let from = self.unguarded_seen.min(events.len());
        // Reads where the last judgment ended, so before that moves on.
        self.note_late_sent();
        self.unguarded_seen = events.len();
        let reported = self.actor.degraded(Task::Upload).is_some();
        if !self.w.no_create_only {
            return Ok(());
        }
        self.judge_replaces(events.get(from..).unwrap_or_default(), reported)
    }

    /// No key went out twice with other pages, read at the store, below the engine.
    ///
    /// Two excuses. A level-0 key an earlier process's put of may still land, sent again by a
    /// later process, or whose newest staged file an outside hand deleted
    /// ([`World::resent_keys`], `docs/decisions/D435.md`, `docs/decisions/D600.md`): the engine
    /// then has no evidence that the id was ever sent. And, on any store, a key above
    /// level 0 whose two sends merged inputs that differ only by keys another hand changed between
    /// them ([`World::foreign`], `docs/decisions/D445.md`, `docs/decisions/D448.md`). They cover
    /// those keys and nothing else. Judged keys are counted, the held keys the law watches apart from the excused
    /// ones; excused keys are counted apart.
    pub(super) fn judge_sent_again(&mut self) -> Result<(), Violation> {
        let held = self.w.remote_recorder.doubted();
        let resent = self.w.resent_keys();
        let watched = held.iter().filter(|key| !resent.contains(key)).count();
        self.report.reach.add(
            "judge.sent_again.judged",
            u64::try_from(watched.saturating_sub(self.sent_again_judged)).unwrap_or(u64::MAX),
        );
        self.sent_again_judged = self.sent_again_judged.max(watched);
        let sent = self.w.remote_recorder.sent_other_pages();
        let fresh = sent.get(self.sent_again_settled..).unwrap_or_default();
        self.sent_again_settled = sent.len();
        let crowded: Vec<FileKey> = self
            .w
            .sent_twice()
            .into_iter()
            .filter(|s| s.contents.len() > 2)
            .map(|s| s.key)
            .collect();
        let again = self.w.remote_recorder.sent_again();
        let fresh_again = again.get(self.sent_again_merged..).unwrap_or_default();
        self.sent_again_merged = again.len();
        let merged = Some((fresh_again, self.w.foreign.as_slice()));
        let upper = fresh
            .iter()
            .filter(|key| key.level() != Level::ZERO)
            .count();
        self.report.reach.add(
            "judge.sent_again.merged",
            u64::try_from(upper).unwrap_or(u64::MAX),
        );
        let excused = excuse_sent_again(fresh, &resent, &crowded, merged)?;
        self.report
            .reach
            .add("judge.sent_again.level_zero_resent", excused.level_zero);
        self.report
            .reach
            .add("judge.sent_again.foreign_input", excused.foreign_input);
        Ok(())
    }

    /// Notes, for each request newly kept to land late, which process sent it, whether that
    /// process has reported, and what the replica held. Asked after each tick and before a
    /// process is replaced, so one process's report never stands for another's request.
    pub(super) fn note_late_sent(&mut self) {
        let late = self.w.remote_raw.wire().map_or(0, |wire| wire.late());
        self.late_sent.truncate(late);
        if self.late_sent.len() == late {
            return;
        }
        let sent = LateSent {
            reported: self.actor.degraded(Task::Upload).is_some(),
            before: self.unguarded_seen,
            events: self.w.remote_recorder.events().len(),
            told: self.w.high.at_least(self.now()),
            files: self.w.remote_raw.stored(),
            distrusted: self.w.distrusted(),
            process: self.processes,
            copies_lost: self.copies_lost.len(),
        };
        self.late_sent.resize(late, sent);
    }

    /// Whether a level-0 file a late request from an earlier process put still differs from
    /// this process's staged copy, where a process after the sender booted without staged
    /// copies of what earlier processes put (`Runner::staging_lost_at`): this one, or one
    /// whose staging this one booted from. Its stop for another writer is then right: no
    /// listing or read tells a dead process's request from another writer's file, and `lsr`
    /// refuses to guess (Go would overwrite it). Both facts are the engine's own: a boot
    /// cause, and the bytes it staged (docs/decisions/D399.md, D407.md).
    pub(super) fn late_from_earlier_stands(&self) -> bool {
        self.late_from_earlier.iter().any(|key| {
            self.w.staged_level_zero().contains(&staged_key_of(*key))
                && self.w.staging_departs_from_remote(*key).unwrap_or(false)
        })
    }

    /// The running process ends: of what it could not know of, only the copies it leaves staged
    /// count from here on ([`Stager`]).
    pub(super) fn pin_late_unseen(&mut self) {
        let w = &self.w;
        self.late_unseen.retain_mut(|late| match late.stager {
            Stager::Ended(_) => true,
            Stager::Running => w
                .staged_digest(&staged_key_of(late.key))
                .map(|digest| late.stager = Stager::Ended(digest))
                .is_some(),
        });
    }

    /// Whether files of two page sizes (`sizes`, the replica's last) are what an earlier process's
    /// put of the first file leaves when it lands late (docs/decisions/D719.md): the replica was
    /// empty when the next process booted with nothing staged, so that process stages its files at
    /// the size the database has now, and the old put took a name nothing had held. All of these
    /// must hold:
    /// - the replica holds one file, the first transaction's at level 0, and its bytes are those
    ///   the late request put, the only put ever to land under that name: one that lands over
    ///   another can take a restore back (docs/decisions/D716.md);
    /// - staging holds the engine's own copy of that key, staged by a process that booted before
    ///   the landing;
    /// - every staged file has one page size.
    ///
    /// The engine then finds the name taken and stops for another writer. It publishes nothing
    /// beside the old file: that fails the run.
    pub(super) fn late_first_file(&self, sizes: &[(FileKey, lsr_ltx::PageSize)]) -> bool {
        let held = self.w.remote_raw.stored();
        let ([only], Some((_, staged))) = (held.as_slice(), sizes.split_last()) else {
            return false;
        };
        let key = only.key;
        let first = FileKey::new(
            Level::SNAPSHOT,
            lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN),
        );
        let staged_key = staged_key_of(key);
        let copy_size = staged
            .iter()
            .find_map(|(at, size)| (*at == staged_key).then_some(size));
        let (now, copy) = (
            self.w.remote_raw.landed()(&key),
            self.w.staged_digest(&staged_key),
        );
        let events = self.w.remote_recorder.events();
        let puts = events
            .iter()
            .filter(|event| matches!(event, RecorderEvent::Put { key: put, .. } if *put == key));
        key == first
            && puts.count() == 1
            && copy_size.is_some_and(|size| staged.iter().all(|(_, other)| other == size))
            && self.late_unseen.iter().any(|late| {
                late.key == key
                    && now == Some(late.digest)
                    && match late.stager {
                        Stager::Running => true,
                        Stager::Ended(digest) => copy == Some(digest),
                    }
            })
    }

    /// Whether files of two page sizes (`sizes`) are what is left when that old put lands after
    /// the next process published its own first file and went on (docs/decisions/D787.md): over the
    /// new file where the store takes any put, or under its freed name once retention deleted it.
    /// The replica's first file must hold the older of its two contents
    /// ([`crate::oracle::older_held`]), another file must stand past it, so that a restore past the
    /// first is refused and not taken back, and every other file must have one page size. A file past
    /// the first must have been published before the old put landed: an engine that meets the old
    /// file alone, at another page size, has to stop, and one that goes on over it fails the run.
    pub(super) fn late_under_newer(
        &self,
        sizes: &[(FileKey, lsr_ltx::PageSize)],
    ) -> Result<bool, Violation> {
        let first = lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN);
        let key = FileKey::new(Level::SNAPSHOT, first);
        let remote = &self.w.remote_raw;
        let files = crate::oracle::replica_files(remote);
        let past = files.iter().any(|file| file.key.range() != first);
        let recorder = &self.w.remote_recorder;
        let events = recorder.events();
        let put = |event: &RecorderEvent| match event {
            RecorderEvent::Put { key, .. } => Some(*key),
            RecorderEvent::Delete { .. } => None,
        };
        let went_on = events
            .iter()
            .rposition(|event| put(event) == Some(key))
            .filter(|landed| recorder.put_landed_late(*landed))
            .is_some_and(|landed| {
                // A bucket rollback takes back what was published before it.
                let mut before = events.iter().enumerate().take(landed);
                before.any(|(place, event)| {
                    put(event).is_some_and(|key| {
                        key.range() != first && place >= recorder.held_since(&key)
                    })
                })
            });
        let mut others = sizes
            .iter()
            .filter(|(at, _)| *at != key)
            .map(|(_, size)| size);
        let one_size = others
            .next()
            .is_some_and(|size| others.all(|other| other == size));
        if !past || !went_on || !one_size {
            return Ok(false);
        }
        let older = crate::oracle::older_held(remote, &files, &self.w.sent_twice())?;
        Ok(older.iter().any(|one| one.key == key))
    }

    /// A running engine that stopped for another writer over a file this database's own earlier
    /// process put: a request that process sent landed late, after staging lost the file it sent
    /// (damage, a wipe) and the app committed on, so the replica holds a whole LTX file under a
    /// key past the engine's confirmed position that the engine never staged. Nothing in the
    /// object tells it from another writer's, and a snapshot above it would interleave two
    /// histories, so the stop is the engine's documented answer (`Actor::diverged`), as a boot's
    /// refusal of the same object is (`Runner::after_refusal`). The operator then starts the
    /// engine again, and its boot judges the object as recovery does (docs/decisions/D491.md).
    /// The stop is excused once per such object, only while it stands at the bytes the late
    /// request put, at the id the engine uploads next, with staging not holding those bytes, and
    /// no file of the other writer's stands. With nothing confirmed on the replica yet, the id is
    /// the first one, and the stop is excused only where the replica holds that object alone,
    /// staging holds nothing under it, and a staged copy under the key was taken by an outside hand
    /// or damaged on disk since the send (docs/decisions/D685.md, D690.md): a copy lost or damaged
    /// before the send excuses nothing there.
    pub(super) fn own_late_stop(&mut self, step: Step) -> Result<Step, Violation> {
        if step != Step::Stopped(StopCause::OtherWriter)
            || self.actor.refused_through().is_some()
            || self.own_late.is_empty()
            || self.foreign_stands()?
        {
            return Ok(step);
        }
        let landed = self.w.remote_raw.landed();
        // The id the engine uploads next, which its listing judged the object at.
        let confirmed = self.actor.replicated();
        let staged = self.w.staged_level_zero();
        // Nothing confirmed also follows a relist after a rollback, over a replica that holds
        // files: only a replica that holds the late object alone is the case excused here.
        let held = self.w.remote_raw.stored();
        let mut stands = None;
        for (at, late) in self.own_late.iter().enumerate() {
            let key = &late.key;
            let uploads_next = match confirmed {
                Some(confirmed) => Some(key.range().min()) == confirmed.next(),
                None => {
                    key.range().min() == lsr_ltx::Txid::MIN
                        && late.copies_lost
                        && !staged.contains(&staged_key_of(*key))
                        && held.iter().all(|info| info.key == *key)
                }
            };
            if landed(key) == Some(late.digest)
                && uploads_next
                && self
                    .w
                    .staging_departs_from_remote(*key)
                    .map_err(|err| bug_fault(format!("reading the stores failed: {err}")))?
            {
                stands = Some(at);
                break;
            }
        }
        let Some(at) = stands else {
            return Ok(step);
        };
        // One excuse per object: a stop over it again, after the restart's boot, is the engine's.
        self.own_late.remove(at);
        self.report.reach.bump("stop.other_writer.own_late");
        self.restart(CrashKind::Process);
        Ok(Step::Crashed)
    }

    /// D604's other outcome, met by a running engine: an outside hand deleted the staged file
    /// under a key while the replica held this engine's put of it, a local course staged other
    /// pages under the key, and the boot, whose reads of the replica's object came back torn,
    /// took the object for its own torn upload and confirmed below it. Before the course's file
    /// went over it, a read came back honest and showed a whole file other than the staged one,
    /// so the engine stopped for another writer, the answer D604 and BEHAVIOR's BOOT-28 give
    /// when the reads do not lie. The stop is excused once per key, only while every one of these
    /// holds, below the engine:
    /// - the stop is a running engine's, not a boot refusal ([`Runner::after_refusal`] judges
    ///   those), and no file of the other writer's stands;
    /// - the key is the one the engine uploads next, its confirmed position plus one;
    /// - an outside deletion took the staged file under it ([`Runner::note_staged_gone`]) and the
    ///   replica still holds the bytes it held then, with no put of the key since;
    /// - this process began an upload of the key since the deletion, and the last two calls on
    ///   the key before its first such upload are reads of this process's that came back torn, as the boot's tail
    ///   judge needs before it confirms below the key ([`torn_just_before`]);
    /// - staging holds a file staged under the key since the deletion, with other bytes, and the
    ///   store dealt the key no damage.
    ///
    /// The operator then starts the engine again, and its boot refuses the object as BOOT-28 says
    /// ([`Runner::after_refusal`]: `lsr trust-local`, a snapshot). See
    /// docs/decisions/D702.md.
    pub(super) fn course_stop(&mut self, step: Step) -> Result<Step, Violation> {
        if step != Step::Stopped(StopCause::OtherWriter)
            || self.actor.refused_through().is_some()
            || self.foreign_stands()?
        {
            return Ok(step);
        }
        let Some(next) = self
            .actor
            .replicated()
            .map_or(Some(lsr_ltx::Txid::MIN), lsr_ltx::Txid::next)
        else {
            return Ok(step);
        };
        let key = if next == lsr_ltx::Txid::MIN {
            FileKey::new(
                Level::SNAPSHOT,
                lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN),
            )
        } else {
            FileKey::new(Level::ZERO, lsr_ltx::TxidRange::single(next))
        };
        let Some(at) = self.staged_gone.iter().rposition(|gone| gone.key == key) else {
            return Ok(step);
        };
        let Some(gone) = self.staged_gone.get(at).copied() else {
            return Ok(step);
        };
        let events = self.w.remote_recorder.events();
        let untouched =
            self.w.remote_raw.landed()(&key) == Some(gone.held)
                && !events.get(gone.events..).unwrap_or_default().iter().any(
                    |event| matches!(event, RecorderEvent::Put { key: put, .. } if *put == key),
                );
        // The first upload of the course's file this process began over the key: the boot
        // confirmed below the key on the reads just before it, which must have lied. A retry of
        // that upload is judged by the same reads.
        let seen = self.w.remote_faults.seen();
        let life = self.w.remote_faults.life();
        let begun = (gone.seen..seen.len()).find(|at| {
            seen.get(*at)
                .is_some_and(|call| call.key == key && call.what == Saw::Begin && call.life == life)
        });
        let lied = begun.is_some_and(|begun| torn_just_before(&seen, gone.seen, key, begun));
        let staged_key = crate::store::staged_key_of(key);
        let staged = (self.w.staging_recorder.events().get(gone.staged..))
            .unwrap_or_default()
            .iter()
            .any(
                |event| matches!(event, RecorderEvent::Put { key: put, .. } if *put == staged_key),
            )
            && self.w.staged_level_zero().contains(&staged_key);
        let departs = self
            .w
            .staging_departs_from_remote(key)
            .map_err(|err| bug_fault(format!("reading the stores failed: {err}")))?;
        if gone.stop_excused
            || !untouched
            || !lied
            || !staged
            || !departs
            || self.w.remote_faults.dealt().contains(&key)
        {
            return Ok(step);
        }
        if let Some(gone) = self.staged_gone.get_mut(at) {
            gone.stop_excused = true;
        }
        self.report
            .reach
            .bump("stop.other_writer.outside_staged_delete");
        self.restart(CrashKind::Process);
        Ok(Step::Crashed)
    }

    /// Delivers the late request at `at` and judges what it replaced by what the process that
    /// sent it had reported; whether there was one.
    pub(super) fn land_late(&mut self, at: usize) -> Result<bool, Violation> {
        let from = self.w.remote_recorder.events().len();
        let landed = self.w.remote_raw.landed();
        let before: Vec<(FileKey, u64)> = (self.w.remote_raw.stored().iter())
            .filter_map(|info| landed(&info.key).map(|digest| (info.key, digest)))
            .collect();
        if !self.w.land_late(at) {
            return Ok(false);
        }
        self.note_landed_over_foreign(from, &before);
        let sent = (at < self.late_sent.len()).then(|| self.late_sent.remove(at));
        let reported = sent.as_ref().is_some_and(|sent| sent.reported);
        let events = self.w.remote_recorder.events();
        if let Some(sent) = &sent {
            let took = self.w.late_delete_took(
                sent.before..sent.events,
                sent.told,
                &sent.distrusted,
                &sent.files,
                from..events.len(),
            );
            self.report.reach.add(
                "late_delete.took_a_rewritten_key",
                u64::try_from(took.rewritten).unwrap_or(u64::MAX),
            );
            self.report.reach.add(
                "late_delete.took_a_file_under_one",
                u64::try_from(took.under).unwrap_or(u64::MAX),
            );
        }
        // A level-0 put left in doubt, by an earlier process or by an outside deletion of the
        // newest staged file (docs/decisions/D435.md, D600.md), lands over the other content the
        // engine sent since under the same key: the replica goes back to the older commit, which
        // no report of the engine's can follow, as the accepted limit says
        // (docs/decisions/D460.md). Only a key sent with
        // exactly two contents, the newest file on the replica, whose bytes the landing changed,
        // excuses the next `Latest`, and only onto the database of the commit the landed bytes
        // were staged from.
        let twice = self.w.sent_twice();
        let now_held = self.w.remote_raw.landed();
        let stored = self.w.remote_raw.stored();
        let newest = stored.iter().map(|info| info.key.range().max()).max();
        let back_to = events
            .get(from..)
            .unwrap_or_default()
            .iter()
            .find_map(|event| {
                let RecorderEvent::Put { key, .. } = event else {
                    return None;
                };
                let sent = twice
                    .iter()
                    .find(|sent| sent.key == *key && sent.contents.len() == 2)?;
                let now = now_held(key)?;
                let changed = before
                    .iter()
                    .any(|(held, digest)| held == key && *digest != now);
                let commit = (sent.contents.iter())
                    .find_map(|(digest, commit)| (*digest == now).then_some(*commit))??;
                let image = &self.w.model.rec(commit)?.image;
                (changed && newest == Some(key.range().max()))
                    .then(|| crate::history::image_digest(image))
            });
        let judged = events.get(from..).unwrap_or_default().iter().any(|event| {
            matches!(event, RecorderEvent::Put { key, .. } if twice.iter().any(|sent| sent.key == *key))
        });
        if judged {
            self.report.reach.bump("history.judged.level_zero_resent");
        }
        if let Some(to) = back_to {
            self.w.history.excuse_regression_to(to);
            self.excused_to_from = Some(self.w.remote_recorder.events().len());
            self.report.reach.bump("history.excused.level_zero_resent");
        }
        self.w.taint.landed_late(from..events.len());
        if let Some(sent) = sent.as_ref().filter(|sent| sent.process < self.processes) {
            let taken = self.copies_lost.get(sent.copies_lost..).unwrap_or_default();
            self.own_late
                .extend(events.get(from..).unwrap_or_default().iter().filter_map(
                    |event| match event {
                        RecorderEvent::Put { key, digest, .. } if is_uploaded_tx(*key) => {
                            Some(OwnLate {
                                key: *key,
                                digest: *digest,
                                copies_lost: taken.contains(&staged_key_of(*key)),
                            })
                        }
                        RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
                    },
                ));
        }
        if let Some(sent) = sent {
            let lost_since = self.staging_lost_at.is_some_and(|lost| lost > sent.process);
            if lost_since {
                self.note_late_unseen(from);
            }
            if lost_since && self.actor.booted() {
                let landed = events.get(from..).unwrap_or_default();
                self.late_from_earlier
                    .extend(landed.iter().filter_map(|event| match event {
                        RecorderEvent::Put { key, .. } if is_uploaded_tx(*key) => Some(*key),
                        RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
                    }));
            }
            self.late_landed.push((from..events.len(), sent));
        }
        self.unguarded_seen = events.len();
        if self.w.no_create_only {
            let landed = events.get(from..).unwrap_or_default();
            self.judge_replaces(landed, reported)?;
            self.report.reach.add(
                "remote.replaced_unguarded.late",
                u64::from(landed.iter().any(|event| replaced(event).is_some())),
            );
        }
        Ok(true)
    }

    /// Notes each level-0 object the late request that landed at events `from..` put
    /// ([`LateUnseen`]). A process that has not booted yet will list the object, so under one only
    /// the copy already staged counts.
    fn note_late_unseen(&mut self, from: usize) {
        let booted = self.actor.booted();
        let events = self.w.remote_recorder.events();
        for event in events.get(from..).unwrap_or_default() {
            let RecorderEvent::Put { key, digest, .. } = event else {
                continue;
            };
            let stager = if booted {
                Some(Stager::Running)
            } else {
                self.w
                    .staged_digest(&staged_key_of(*key))
                    .map(Stager::Ended)
            };
            if let Some(stager) = stager.filter(|_| is_uploaded_tx(*key)) {
                self.late_unseen.push(LateUnseen {
                    key: *key,
                    digest: *digest,
                    stager,
                });
            }
        }
    }

    /// Notes each key the late request that landed at events `from..` put over a file of the
    /// other writer's (`before`: the bucket's files just before it landed, by content digest) in
    /// [`World::foreign`]. The other writer's file is told by its bytes, never its length alone.
    fn note_landed_over_foreign(&mut self, from: usize, before: &[(FileKey, u64)]) {
        let events = self.w.remote_recorder.events();
        for event in events.get(from..).unwrap_or_default() {
            let RecorderEvent::Put { key, .. } = event else {
                continue;
            };
            if before
                .iter()
                .any(|(held, digest)| held == key && self.w.go.holds(key, *digest))
            {
                self.w.foreign.push((events.len(), *key));
            }
        }
    }

    fn judge_replaces(
        &mut self,
        events: &[RecorderEvent],
        reported: bool,
    ) -> Result<(), Violation> {
        for event in events {
            let Some(key) = replaced(event) else {
                continue;
            };
            guarded(key, reported)?;
            self.report.reach.bump("remote.replaced_unguarded");
            if self
                .actor
                .degraded(Task::Upload)
                .map(|degraded| degraded.cause)
                == Some(DegradedCause::ConditionalWritesUnsupported)
            {
                self.report.reach.bump("remote.replaced_unguarded.named");
            }
        }
        Ok(())
    }
}

/// The level-0 key `event` replaced, if it did.
fn replaced(event: &RecorderEvent) -> Option<FileKey> {
    match event {
        RecorderEvent::Put { key, mode, .. }
            if *mode == WriteMode::Replace && is_uploaded_tx(*key) =>
        {
            Some(*key)
        }
        RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
    }
}
/// A level-0 replace must be one the process that sent it had reported.
fn guarded(key: FileKey, reported: bool) -> Result<(), Violation> {
    if reported {
        return Ok(());
    }
    Err(Violation::UnguardedReplace {
        key: key.to_string(),
    })
}

/// The reads of one object that D604's tail judge needs to come back torn before it takes the
/// object for its own torn upload.
const TORN_READS: usize = 2;

/// Whether the put of `key` at replica recorder index `put` answers an upload begun after
/// `from` in `seen` whose last `TORN_READS` calls on the key before it began are reads that
/// returned flipped bytes, made by the process that began it. An upload attempt, an honest read
/// or a failed read between them breaks the run; an upload another process began, or one begun before the
/// reads, was judged on no two reads; a put that landed late or under an error answers to no
/// upload the fault layer saw (docs/decisions/D623.md).
fn torn_twice_before(seen: &[KeyCall], from: usize, key: FileKey, put: usize) -> bool {
    let Some(begun) = seen.iter().find_map(|call| match call.what {
        Saw::Landed { begun } if call.key == key && call.at.checked_sub(1) == Some(put) => {
            Some(begun)
        }
        Saw::Landed { .. } | Saw::HonestRead | Saw::TornRead | Saw::FailedRead | Saw::Begin => None,
    }) else {
        return false;
    };
    torn_just_before(seen, from, key, begun)
}

/// Whether the last `TORN_READS` calls on `key` in `seen` after `from` and before the upload
/// begun at `begun` are reads that returned flipped bytes, made by the process that began it.
fn torn_just_before(seen: &[KeyCall], from: usize, key: FileKey, begun: usize) -> bool {
    let Some(begin) = seen.get(begun) else {
        return false;
    };
    let last: Vec<&KeyCall> = seen
        .get(from..begun)
        .unwrap_or_default()
        .iter()
        .rev()
        .filter(|call| call.key == key && !matches!(call.what, Saw::Landed { .. }))
        .take(TORN_READS)
        .collect();
    last.len() == TORN_READS
        && last
            .iter()
            .all(|call| call.what == Saw::TornRead && call.life == begin.life)
}

#[cfg(test)]
mod tests {
    use lsr_core::WriteMode;
    use lsr_ltx::Timestamp;

    use lsr_core::FileKey;

    use std::collections::BTreeMap;

    use super::{Excused, excuse_sent_again, guarded, inputs_replaced, replaced};
    use crate::oracle::Violation;
    use crate::store::RecorderEvent;
    use crate::store::{InputsAt, SentAgain};
    use crate::testkit::fkey;

    fn put(mode: WriteMode) -> RecorderEvent {
        RecorderEvent::Put {
            key: lsr_core::FileKey::staged(lsr_ltx::Txid::new(1).unwrap()),
            mode,
            header: None,
            origin: None,
            created_at: Timestamp::from_unix_millis(1),
            size: 1,
            digest: 1,
            begun: Timestamp::from_unix_millis(1),
            at: Timestamp::from_unix_millis(1),
            high: Timestamp::from_unix_millis(1),
        }
    }

    /// A replace nothing reported still fails, late or not; a create-only write is no replace.
    #[test]
    fn an_unreported_replace_fails() {
        let key = replaced(&put(WriteMode::Replace)).unwrap();
        assert!(matches!(
            guarded(key, false),
            Err(Violation::UnguardedReplace { .. })
        ));
        guarded(key, true).unwrap();
        assert!(replaced(&put(WriteMode::New)).is_none());
    }

    /// A key is excused only when it is a level-0 key resent across processes or deleted in
    /// doubt: the same key with neither, an early deletion of another id (a reuse at a higher id
    /// long after, with no deletion involved), or another level is a violation.
    #[test]
    fn a_level_zero_resend_excuses_only_the_keys_resent_in_doubt() {
        let key = fkey(0, 4, 4);
        let violates = |sent: &[FileKey], deleted: &[FileKey], crowded: &[FileKey]| {
            matches!(
                excuse_sent_again(sent, deleted, crowded, None),
                Err(Violation::KeySentWithOtherPages { .. })
            )
        };
        assert!(violates(&[key], &[], &[]));
        // Id 5 was deleted early with nothing in flight; id 40 is reused much later.
        assert!(violates(&[fkey(0, 40, 40)], &[fkey(0, 5, 5)], &[]));
        assert!(violates(&[fkey(1, 4, 4)], &[key], &[]));
        assert!(violates(&[key, fkey(0, 3, 3)], &[key], &[]));
        // The excuse is for two contents: a key sent a third is the engine's.
        assert!(violates(&[key], &[key], &[key]));
        let deleted = |n| {
            Ok(Excused {
                level_zero: n,
                foreign_input: 0,
            })
        };
        assert_eq!(excuse_sent_again(&[key], &[key], &[], None), deleted(1));
        assert_eq!(
            excuse_sent_again(&[key, fkey(0, 6, 6)], &[fkey(0, 6, 6), key], &[], None),
            deleted(2)
        );
        assert_eq!(excuse_sent_again(&[], &[], &[], None), deleted(0));
    }

    /// The pages digest every test merge comes to.
    const MERGED: u64 = 77;
    /// The pages digest every test merge of a chain comes to.
    const CHAIN: u64 = 90;

    fn sent(at: usize, inputs: &[(FileKey, u64)]) -> InputsAt {
        InputsAt {
            at,
            inputs: inputs.iter().copied().collect::<BTreeMap<_, _>>(),
            merged: Some(MERGED),
            chains: vec![CHAIN],
        }
    }

    /// A merge sent again with other pages is excused only when its inputs differ, and only by
    /// keys another hand changed between the two sends, and the second send is the merge of its
    /// inputs as the store held them. The canaries: the same inputs both times are the engine's
    /// own other pages, and a second send that is not that merge is laundered; both fail.
    #[test]
    fn a_merge_sent_again_is_excused_only_by_inputs_another_hand_changed() {
        let (a, b) = (fkey(0, 1, 2), fkey(0, 3, 3));
        let again = |first: InputsAt, second: InputsAt| SentAgain {
            key: fkey(9, 1, 3),
            first,
            again: second,
            pages: MERGED,
            first_pages: MERGED,
        };
        let changed = again(sent(4, &[(a, 1), (b, 2)]), sent(9, &[(a, 1), (b, 3)]));
        assert!(inputs_replaced(&changed, &[(6, b)]));
        // The canary: unchanged inputs excuse nothing, whatever another hand touched.
        let same = again(sent(4, &[(a, 1), (b, 2)]), sent(9, &[(a, 1), (b, 2)]));
        assert!(!inputs_replaced(&same, &[(6, b)]));
        // A changed key no other hand touched, or touched outside the window.
        assert!(!inputs_replaced(&changed, &[]));
        assert!(!inputs_replaced(&changed, &[(6, a)]));
        assert!(!inputs_replaced(&changed, &[(3, b)]));
        // A touch at the first send's own place counts: a merge reads its inputs after it
        // begins, and the recorder's length does not order a touch against that read.
        assert!(inputs_replaced(&changed, &[(4, b)]));
        assert!(!inputs_replaced(&changed, &[(10, b)]));
        // Two changed keys and only one touched by another hand.
        let both = again(sent(4, &[(a, 1), (b, 2)]), sent(9, &[(a, 5), (b, 3)]));
        assert!(!inputs_replaced(&both, &[(6, b)]));
        // A key added or gone between the sends is a change too.
        let added = again(sent(4, &[(a, 1)]), sent(9, &[(a, 1), (b, 3)]));
        assert!(inputs_replaced(&added, &[(5, b)]));
        // Laundering: the inputs changed by another hand, but the second send is not their
        // merge (a stale or short input list, a snapshot read from elsewhere).
        let laundered = SentAgain {
            pages: MERGED + 1,
            ..changed.clone()
        };
        assert!(!inputs_replaced(&laundered, &[(6, b)]));
        // A second send that is the merge of a chain of its inputs, as the engine merges, is a
        // merge; so is a first send that is either. A first send that is neither is the
        // engine's own other pages, whatever changed after it.
        let chained = SentAgain {
            pages: CHAIN,
            first_pages: CHAIN,
            ..changed.clone()
        };
        assert!(inputs_replaced(&chained, &[(6, b)]));
        let stray_first = SentAgain {
            first_pages: MERGED + 1,
            ..changed.clone()
        };
        assert!(!inputs_replaced(&stray_first, &[(6, b)]));
        let undecoded = SentAgain {
            again: InputsAt {
                merged: None,
                ..changed.again.clone()
            },
            ..changed.clone()
        };
        assert!(!inputs_replaced(&undecoded, &[(6, b)]));

        // Through the judge: never without the record of both sends, and never at level 0.
        let key = fkey(9, 1, 3);
        let foreign = [(6, b)];
        let merged = Some((std::slice::from_ref(&changed), foreign.as_slice()));
        assert_eq!(
            excuse_sent_again(&[key], &[], &[], merged),
            Ok(Excused {
                level_zero: 0,
                foreign_input: 1
            })
        );
        assert!(matches!(
            excuse_sent_again(&[key], &[], &[], None),
            Err(Violation::KeySentWithOtherPages { .. })
        ));
        let canary = Some((std::slice::from_ref(&same), foreign.as_slice()));
        assert!(matches!(
            excuse_sent_again(&[key], &[], &[], canary),
            Err(Violation::KeySentWithOtherPages { .. })
        ));
        let zero = SentAgain {
            key: fkey(0, 3, 3),
            ..changed.clone()
        };
        let at_zero = Some((std::slice::from_ref(&zero), foreign.as_slice()));
        assert!(matches!(
            excuse_sent_again(&[fkey(0, 3, 3)], &[], &[], at_zero),
            Err(Violation::KeySentWithOtherPages { .. })
        ));
        // One record serves one send: a third send of the key has none left.
        assert!(matches!(
            excuse_sent_again(&[key, key], &[], &[], merged),
            Err(Violation::KeySentWithOtherPages { .. })
        ));
    }
}
