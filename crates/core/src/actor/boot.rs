//! The boot's pure steps: what the replica and the staging directory hold at start, what each
//! says about the other, and which course the engine begins on. The free functions are apart from
//! `Actor` because they decide over typed inputs and touch no engine field; the `Actor` methods
//! after them run a boot, call them and own the retries.

use super::*;
use crate::fault::role::{Local, Remote};
use crate::witness_record::log::RecordLog;

pub(super) struct Booted {
    /// The newest staged file, or the replica's newest level-0 file.
    pub(super) newest_staged: Option<NewestStagedFile>,
    /// What recovery makes of it.
    pub(super) recovered: Recovered,
    /// The replica's page size, as far as boot could tell.
    pub(super) page_size: Option<PageSize>,
    /// The replica's newest transaction, when the boot refused to build on
    /// files above the newest staged file that nothing vouched for.
    pub(super) refused_through: Option<Txid>,
}

/// Why a boot step did not finish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BootStep {
    /// A fault; the boot runs again by its policy.
    Fault(Fault),
    /// The boot would drop staged files the replica holds, and needs this
    /// takeover durable first.
    Vouch(TakeoverRecord),
    /// The replica holds another writer's file through this transaction:
    /// the boot stops with `OtherWriter`.
    Refused(Txid),
    /// The identity check's restore of the replica's state at this transaction has reads
    /// left: the next ticks read on, and the boot after them compares.
    Checking(Txid),
}

impl From<Fault> for BootStep {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

/// Whether a boot needs replica files above the local position vouched for
/// (`crate::takeover`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Takeover {
    /// No: the configuration continues past another writer.
    Off,
    /// The live WAL's word, or this takeover record covering them.
    Vouch(Option<TakeoverRecord>),
}

/// What a boot needs before it builds on replica files above the local
/// position: the newest staged transaction before the boot dropped any of
/// its own staged files (a drop of this engine's own files never makes the
/// replica's foreign).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BootGate {
    pub(super) takeover: Takeover,
    pub(super) local: Option<Txid>,
    /// The replica's newest level-0 id the boot's listing showed, confirmed or judged torn.
    pub(super) listed: Option<Txid>,
}

impl BootGate {
    /// The newest id staging or the takeover record held when the boot began: this engine's own.
    pub(super) fn held(self) -> Option<Txid> {
        let record = match self.takeover {
            Takeover::Vouch(record) => record.map(TakeoverRecord::txid),
            Takeover::Off => None,
        };
        self.local.max(record)
    }

    /// Whether the replica's newest transaction `tip` is above the local
    /// position.
    fn above(self, tip: Txid) -> bool {
        self.local < Some(tip)
    }

    /// Before the boot drops staged files: the takeover that keeps what
    /// staging vouched for once they are gone, unless the held record covers
    /// it already. That is `local`, capped at the replica's newest key: the
    /// confirmed `tip`, or a newer level-0 key judged torn (it may be this
    /// engine's own upload, read wrong), as listed. Pending files above every replica key vouch for
    /// nothing there, so one put back from a backup never raises it.
    ///
    /// A drop that takes the staged file at the replica's next id may leave a put of it in
    /// flight: the record then reaches the id after it too, the two ids the bridge takes
    /// (`docs/decisions/D425.md`), so the next boot remembers the doubt and takes a stale bridge
    /// that lands first as its own.
    pub(super) async fn vouch<R: Remote>(
        self,
        remote: &R,
        tip: Option<Txid>,
        from: Txid,
    ) -> Result<(), BootStep> {
        let Takeover::Vouch(record) = self.takeover else {
            return Ok(());
        };
        let covers = |txid: Txid| record.is_some_and(|record| record.covers(txid));
        let Some(local) = self.local.filter(|local| !covers(*local)) else {
            return Ok(());
        };
        let listed = newest_replica_level_zero(remote)
            .await?
            .map(|info| info.key.range().max());
        // Early returns, not `Option::map` with `min` and a guarded match: rustc 1.95 to at
        // least 1.102 (1.94 was sound) miscompiles that form with optimization in some
        // instantiations, so an empty replica read as transaction zero and a boot that dropped
        // staged files asked for a takeover through zero forever. LLVM's SimplifyCFG hoists the
        // `umin` out of `map` keeping its nonzero range attributes, InstCombine folds the
        // `None` arm into it, and EarlyCSE then proves the result nonzero
        // (https://github.com/llvm/llvm-project/issues/245656, tracked for rustc at
        // https://github.com/rust-lang/rust/issues/166505). `just test-opt` runs the scenarios
        // that catch it.
        let Some(replica) = tip.max(listed) else {
            return Ok(());
        };
        let through = boot_drop_through(tip, replica, local, from);
        if covers(through) {
            return Ok(());
        }
        Err(BootStep::Vouch(TakeoverRecord::through(through)))
    }

    /// The newest id a put of a process before this one may still be in flight for, past the
    /// confirmed `tip` or past the newest key the listing showed (read torn, so not confirmed):
    /// staging did not end there when the boot began (it held a file past it, which may have
    /// been sent, is behind it, or is new), or the takeover record reaches past it (a drop's
    /// memory, `Self::vouch`). Staging that ends exactly there shows nothing was sent past it: a
    /// file is staged and synced before its put. Over an empty replica it is id 1
    /// ([`crate::reach::boot_doubt`]).
    pub(super) fn doubt(self, tip: Option<Txid>) -> Option<Txid> {
        let record = match self.takeover {
            Takeover::Vouch(record) => record,
            Takeover::Off => None,
        };
        boot_doubt(tip, self.listed, self.local, record)
    }

    /// Whether the meta directory is brand new: nothing staged when the boot began and no
    /// takeover record. Only then does a refusal ask whether the local database is the
    /// replica's state (`crate::identity`); either is a record of this engine's past, and the
    /// gate's own rules judge with it (`docs/decisions/D176.md`).
    const fn fresh(self) -> bool {
        self.local.is_none() && matches!(self.takeover, Takeover::Vouch(None))
    }

    /// Whether replica files through `tip` that the WAL did not vouch for
    /// stop the boot.
    fn refuses(self, tip: Txid) -> bool {
        match self.takeover {
            Takeover::Off => false,
            Takeover::Vouch(record) => !record.is_some_and(|record| record.covers(tip)),
        }
    }
}

/// Removes the scratch files a killed process's uploads left, in staging and in the replica.
/// A crash loop otherwise leaves one per boot, each as large as the file it was writing; at
/// boot nothing of this engine is uploading yet. A failure is the directory's, which every
/// upload and prune needs too.
///
/// The replica's sweep is best effort, as Go's nothing is: S3 policies that allow all Go needs
/// do not allow listing or aborting multipart uploads, and a refusal there says nothing about
/// the replica's contents. A refusal for want of permission is noted in `denied`, skipped, and
/// not asked again by this process; the listing right after fails the same way if the
/// permission it needs is missing too. Any other failure is the replica not answering.
async fn remove_scratch<L: Local, R: Remote>(
    staging: &L,
    remote: &R,
    denied: &mut bool,
) -> Result<(), Fault> {
    staging
        .remove_scratch()
        .await
        .map_err(|err| L::fault(&err))?;
    if *denied {
        return Ok(());
    }
    match remote.remove_scratch().await {
        Ok(_) => Ok(()),
        Err(StoreError::Denied {
            why: Denied::Permission,
            ..
        }) => {
            *denied = true;
            Ok(())
        }
        Err(err) => Err(R::fault(&err)),
    }
}

/// What boot's listing and sweep deleted from staging, from which transaction on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Dropped {
    Nothing,
    /// A staged file that failed verification twice, and every one after it.
    Unreadable(Txid),
    /// The staged files from the replica's newest level-0 transaction on:
    /// the replica holds another verifying file under that key.
    Diverged(Txid),
}

/// Boot's scratch removal and listing: the upload state to start from, the transaction the
/// staged files diverge from the replica at, if they do, and the gate. Nothing in staging is
/// read or deleted here: a boot that cannot reach the replica leaves it as it found it.
pub(super) async fn boot_listing<L: Local, R: Remote>(
    staging: &L,
    remote: &R,
    denied: &mut bool,
    takeover: Takeover,
) -> Result<Listed, BootStep> {
    remove_scratch(staging, remote, denied).await?;
    // Where staging stood before this boot dropped anything of its own: the
    // position replica files must be vouched for above.
    let newest = newest_level_zero(staging).await?;
    let local = newest.map(|info| info.key.range().max());
    let bridge = newest.is_some_and(|info| info.key.range().min() != info.key.range().max());
    // At boot a replica ahead of the local newest staged file is `recover`'s to judge (a
    // snapshot after it), not the uploader's (a stop), so the listing names no newest staged file.
    let start = UploadState::ListFirst { confirmed: None };
    let other_writer = match takeover {
        Takeover::Off => OtherWriter::ContinueAndInterleaveHistories,
        Takeover::Vouch(_) => OtherWriter::Stop,
    };
    let listed = crate::upload::list_step(
        start,
        staging,
        remote,
        Some(Txid::MAX),
        (None, Some(Txid::MAX)),
        other_writer,
        // The boot restamped every unsettled witness at its own time, so no listing it makes
        // can clear one; the first listing after the age bound settles them.
        None,
    )
    .await;
    let (upload, diverged, empty, inventory) = match listed {
        Ok((
            Uploaded {
                state,
                did: Did::Diverged { confirmed: from },
            },
            empty,
            inventory,
        )) => (state, Some(from), empty, inventory),
        Ok((listed, empty, inventory)) => (listed.state, None, empty, inventory),
        Err(failed) => return Err(failed.fault.into()),
    };
    // A key below the newest that another writer put over is judged as a newest key that
    // diverged is: from the lowest such key on.
    let replaced = crate::upload::staged_replaced(staging, &inventory).await?;
    let diverged = match (diverged, replaced) {
        (Some(tail), Some(below)) => Some(tail.min(below)),
        (one, other) => one.or(other),
    };
    Ok(Listed {
        upload,
        diverged,
        gate: BootGate {
            takeover,
            local,
            listed: inventory
                .level(Level::ZERO)
                .iter()
                .map(|info| info.key.range().max())
                .max(),
        },
        bridge,
        empty,
        inventory,
    })
}

pub(super) struct Listed {
    pub(super) upload: UploadState,
    /// The staged files from this transaction on hold other content than the replica's
    /// newest level-0 file.
    diverged: Option<Txid>,
    /// What replica files above the local position need.
    pub(super) gate: BootGate,
    /// The newest staged file when the boot began is a bridge (`crate::sync::Step::Snapshot`,
    /// `crate::sync::Step::Bridge`).
    pub(super) bridge: bool,
    /// The levels 1 to 8 the listing found empty, which maintenance need not list again.
    pub(super) empty: EmptyLevels,
    /// The whole listing, which the counter check plans its walk on.
    inventory: Inventory,
}

pub(super) struct BootStaged {
    pub(super) upload: UploadState,
    /// What was deleted from staging for diverging or failing verification.
    pub(super) dropped: Dropped,
    /// The first pending file deleted, with those after it, for not following the file
    /// before it.
    pub(super) refused: Option<Txid>,
    /// The tokens of the pending files left.
    pub(super) tokens: Vec<Witnessed>,
    /// The files the pass read, for recovery.
    pub(super) scanned: Scanned,
    /// The page checksum table and the quiet files, from the same reads.
    pub(super) seeding: Seeding,
}

/// Judges the staged files against the listed replica: drops the ones that diverged from it,
/// then reads every one the replica may still need, once (`crate::witness::scan`).
///
/// A replica newest level-0 file that verifies and differs from the staged
/// copy under the same key is another writer's unless a takeover record
/// covers it: this engine uploads only from witnessed, synced staged copies
/// and keeps a takeover record before deleting its own, so without an
/// operator's hand a boot divergence is a second writer (the contested id).
/// The boot refuses it before touching staging (`BootStep::Refused`).
///
/// One read never condemns a file. The first staged file that fails verification is deleted,
/// with all after it, only when it is `suspect`, the file a read on an earlier tick failed on;
/// otherwise it becomes the suspect and the boot fails with `StagedLost`, to read it again on
/// the next try. A pass that finds nothing wrong leaves `suspect` as it was: the boot clears it
/// once it is booted, so a boot that stops part-way (`BootStep::Checking`) keeps the doubt
/// `Actor::doubt_newest_read` raised on an earlier try. The first pending file that does not follow the file before it is deleted,
/// with all after it, once a second pass agrees; two passes that disagree retry the boot.
///
/// The listing leaves a torn newest key unconfirmed, for its staged copy to
/// be uploaded over it. When that copy is the file refused and a read finds
/// the key on the replica (a read, since a listing may lag), the key stays as
/// the replica holds it and is confirmed: new content never takes a
/// transaction the replica holds, so the snapshot goes above it.
async fn boot_staged<L: Local, R: Remote, W: std::io::Read + std::io::Seek>(
    (staging, remote): (&L, &R),
    listed: Listed,
    suspect: &mut Option<FileKey>,
    mut wal: Option<BootWal<'_, W>>,
    unsent: &Unsent<'_>,
) -> Result<BootStaged, BootStep> {
    let Listed {
        mut upload,
        diverged,
        gate,
        bridge: _,
        empty: _,
        inventory: _,
    } = listed;
    let tip = upload.confirmed();
    // The staged files from `from` on cannot continue the replica: unless
    // the replica's object is another writer's, they go, and recovery
    // snapshots above what the replica holds.
    if let Some(from) = diverged {
        if let Some(tip) = tip.filter(|tip| gate.refuses(*tip)) {
            return Err(BootStep::Refused(tip));
        }
        gate.vouch(remote, tip, from).await?;
        drop_staged_from(staging, from, unsent, Remember::Record).await?;
    }
    let Scan {
        tokens,
        bad,
        scanned,
        seeding,
    } = scan(
        staging,
        Base::Replica(remote, tip),
        wal.as_mut().map(BootWal::reborrow),
    )
    .await?;
    let (lost, refused) = match bad {
        None => (None, None),
        Some((key, Bad::Unreadable)) if *suspect != Some(key) => {
            *suspect = Some(key);
            return Err(Fault::StagedLost.into());
        }
        Some((key, Bad::Unreadable)) => {
            let from = key.range().min();
            gate.vouch(remote, tip, from).await?;
            drop_staged_from(staging, from, unsent, Remember::Record).await?;
            (Some(from), None)
        }
        Some(refused @ (key, Bad::Unchained)) => {
            if scan(staging, Base::Replica(remote, tip), wal).await?.bad != Some(refused) {
                return Err(Fault::LocalIo.into());
            }
            let from = key.range().min();
            gate.vouch(remote, tip, from).await?;
            drop_staged_from(staging, from, unsent, Remember::Record).await?;
            // A read, not a listing: a listing may lag the replica's writes, and one that
            // leaves the key out would let new content take a transaction the replica holds.
            let held = crate::store::exists(remote, &key)
                .await
                .map_err(|err| R::fault(&err))?;
            if held && tip.map_or(Some(Txid::MIN), Txid::next) == Some(from) {
                upload = UploadState::At(Some(from));
            }
            (None, Some(from))
        }
    };
    let dropped = match (diverged, lost) {
        (Some(from), _) => Dropped::Diverged(from),
        (None, Some(from)) => Dropped::Unreadable(from),
        (None, None) => Dropped::Nothing,
    };
    Ok(BootStaged {
        upload,
        dropped,
        refused,
        tokens,
        scanned,
        seeding,
    })
}

/// The boot's reader bounded by its committed end.
pub(super) fn boot_wal_of<R>(
    reader: Option<&mut WalReader<R>>,
    committed: CommittedEnd,
) -> Option<BootWal<'_, R>> {
    reader.map(|reader| BootWal { reader, committed })
}

pub(super) struct Judged {
    pub(super) staged: BootStaged,
    pub(super) booted: Booted,
}

/// The page table and the quiet files a boot starts with, from the reads its pass made
/// (`seeding`). Only a boot that continues keeps the table, truncated to the newest staged
/// file's size: a snapshot records every page it reads. The quiet files are kept for every
/// course: a pending file that holds no commit stays no commit when this boot takes a snapshot
/// of its own, and dated by its stamp it would trip the age bound after a long pause.
pub(super) async fn boot_seed<R: Remote>(
    remote: &R,
    course: &Course,
    confirmed: Option<Txid>,
    seeding: Seeding,
) -> Result<(PageChecksumTable, crate::failstop::QuietFiles), Fault> {
    let mut seeded = seeding.finish();
    seeded.place(remote, confirmed).await?;
    let table = match course {
        Course::At {
            position,
            snapshot: None,
            ..
        } => {
            seeded.table.truncate(position.commit());
            seeded.table
        }
        Course::At {
            snapshot: Some(_), ..
        }
        | Course::Snapshot { .. }
        | Course::Local(_)
        | Course::Unbooted => PageChecksumTable::new(),
    };
    Ok((table, seeded.quiet))
}

/// The pass over the staged files and recovery. Both judge the WAL on one wal-index read and
/// one reader opened after it, and no range past that committed end.
pub(super) async fn boot_judge<W: WalSource, P: PageSource, C, L: Local, R: Remote>(
    env: &mut Env<'_, W, P, C, L, R>,
    mut listed: Listed,
    (suspect, checks): (&mut Option<FileKey>, Checks<'_>),
    unsent: &Unsent<'_>,
) -> Result<Judged, BootStep> {
    // The length first: a file that shrinks after it shows in the header or the wal-index read
    // after it (a missing WAL, a new generation), never as a short file.
    let len = env.wal.len().map_err(Fault::from_source)?;
    let committed = env.wal.committed().map_err(Fault::from_source)?;
    let mut reader = open_reader(env.wal)?;
    let gate = listed.gate;
    let inventory = std::mem::take(&mut listed.inventory);
    let wal = boot_wal_of(reader.as_mut(), committed.end());
    let stores = (env.staging, env.remote);
    let staged = boot_staged(stores, listed, suspect, wal, unsent).await?;
    let booted = boot_recover(
        env,
        reader.as_mut(),
        (len, committed),
        (staged.upload.confirmed(), &staged.scanned, &inventory),
        gate,
        checks,
    )
    .await?;
    Ok(Judged { staged, booted })
}

/// The newest staged file (or, with none staged, the replica's newest
/// level-0 file), the replica's page size, and what recovery makes of them.
/// A WAL whose page size is not the replica's stops here, before
/// anything is staged.
///
/// When the replica holds transactions past the newest
/// staged file (or anything, with nothing staged), its newest level-0 file is
/// read and checked against the live WAL: a WAL that still holds its range
/// with the same pages (`recover` continues from it) vouches for it, and the
/// engine continues from there. Otherwise, if those files are above where
/// staging stood when the boot began, nothing local vouches for them, and the
/// boot stops with `OtherWriter` unless the gate is off or a takeover record
/// covers them; then the verdict is the one recovery gives without the gate,
/// a snapshot above them.
async fn boot_recover<W: WalSource, P: PageSource, C, L: Local, R: Remote>(
    env: &mut Env<'_, W, P, C, L, R>,
    mut reader: Option<&mut WalReader<W::Wal>>,
    (len, committed): (Option<WalFileLen>, CommittedRead),
    (confirmed, scanned, inventory): (Option<Txid>, &Scanned, &Inventory),
    gate: BootGate,
    (checks, budget): Checks<'_>,
) -> Result<Booted, BootStep> {
    let (staging, remote) = (env.staging, env.remote);
    let end = committed.end();
    let wal = boot_wal_of(reader.as_deref_mut(), end);
    let staged = NewestStagedFile::load_in(staging, wal, scanned).await?;
    // The replica's newest level-0 file stands in for an empty staging
    // directory (a fault reading it is the boot's), and is read for the WAL's
    // word when it is above the local position (one that does not decode
    // gets none).
    let behind = confirmed.filter(|tip| staged.as_ref().map(NewestStagedFile::txid) < Some(*tip));
    let wanted = behind.filter(|tip| staged.is_none() || gate.above(*tip));
    let tip_file = match wanted {
        Some(tip) => {
            let wal = boot_wal_of(reader.as_deref_mut(), end);
            let key = crate::upload::listed_tail(inventory, tip)
                .map_or(FileKey::staged(tip), |info| info.key);
            match NewestStagedFile::load_remote_in(remote, wal, key).await {
                Ok(file) => file,
                Err(Fault::RemoteCorrupt) if staged.is_some() => None,
                Err(fault) => return Err(fault.into()),
            }
        }
        None => None,
    };
    let view = wal_view(len, reader.as_deref(), committed);
    let verdict = tip_file
        .as_ref()
        .map(|file| recover_traced(Some(PositionSource::Boot(file)), &view, confirmed).recovered);
    let vouched = matches!(
        verdict,
        Some(Recovered::Continue(_) | Recovered::WalRestarted(_))
    );
    let unvouched = confirmed.filter(|tip| !vouched && gate.above(*tip));
    // A WAL that vouches for the replica's newest file makes it this engine's to build on, but
    // staging behind it cannot show that nothing was sent past it. In the file's own WAL
    // generation the engine continues from it, and its next file is a bridge of the changes
    // since (`Step::Bridge`, `docs/decisions/D426.md`); over a WAL restarted since, it is a
    // whole copy over the id in doubt (`docs/decisions/D425.md`), not an incremental under
    // its name.
    // The page size comes from the file a boot without the doubt would build on, already read.
    let sized = if vouched {
        tip_file.as_ref()
    } else {
        staged.as_ref().or(tip_file.as_ref())
    };
    let page_size = prefix_page_size(sized, confirmed, remote).await?;
    let newest_staged = match (vouched, gate.doubt(confirmed)) {
        (true, None) => tip_file,
        (true, Some(_)) if matches!(verdict, Some(Recovered::Continue(_))) => tip_file,
        (true, Some(_)) => staged,
        (false, _) => staged.or(tip_file),
    };
    let now = view.header.map(|header| header.page_size());
    let judged = view.header.map(|header| header.salts());
    let refused = unvouched.filter(|tip| gate.refuses(*tip));
    let resized = page_size.zip(now).filter(|(was, now)| was != now);
    let (refused_through, ahead) = match refused {
        Some(tip) if resized.is_none() && gate.fresh() => match page_size {
            Some(page_size) => {
                let check = match checks.take() {
                    Some(check) if check.tip() == tip => check,
                    // The replica's newest moved while this engine, which writes nothing to it
                    // before it boots, restored it: another writer.
                    Some(_) => Check::Unrestorable { tip },
                    None => {
                        // Said in the tick that lists the replica: a tick of its own to announce
                        // it would list the replica again, and a crash between the two would
                        // leave the check unrun.
                        (env.notice)(&Event::CheckingIdentity { tip });
                        let read = (committed, page_size);
                        let wal = reader.as_deref_mut();
                        Check::begin(wal, read, env.db, remote, (tip, budget)).await?
                    }
                };
                if check.going() {
                    *checks = Some(check);
                    return Err(BootStep::Checking(tip));
                }
                let read = (committed, page_size);
                let wal = reader.as_deref_mut();
                let local = identity::local_against_replica(env.wal, wal, read, env.db, check)?;
                match local {
                    Identity::Same => (None, None),
                    Identity::Ahead => (None, Some(tip)),
                    Identity::Other => (Some(tip), None),
                }
            }
            // No page size is no replica to compare with: the refusal stands.
            None => (refused, None),
        },
        Some(_) | None => (refused, None),
    };
    let mut recovered = match (resized, refused_through, ahead) {
        (Some((was, now)), _, _) => Recovered::Stop(StopCause::PageSizeChanged { was, now }),
        (None, Some(_), _) => Recovered::Stop(StopCause::OtherWriter),
        // The database reads as the replica's state plus commits it never got: the snapshot
        // goes above the replica's newest transaction whatever the WAL says.
        (None, None, Some(tip)) => Recovered::Snapshot {
            after: Some(tip),
            cause: SnapshotCause::AheadOfReplica { tip },
        },
        // A boot position holds no read lock, so no verdict here names a broken one; a
        // rewound WAL's event repeats what its snapshot cause carries.
        (None, None, None) => {
            recover_traced(
                newest_staged.as_ref().map(PositionSource::Boot),
                &view,
                confirmed,
            )
            .recovered
        }
    };
    // A start that kept its working folder and snapshots for a WAL it lost may be over an older
    // copy put back meanwhile (issue 541): a counter below the replica's stops it as D214 stops a
    // new working folder's, and `lsr trust-local` (a takeover record through the tip) answers it.
    let mut refused_through = refused_through;
    if let Recovered::Snapshot {
        cause: SnapshotCause::WalMissing | SnapshotCause::GenerationChanged,
        ..
    } = recovered
        && let (Some(tip), Some(page_size)) = (confirmed, page_size)
        && refused_through.is_none()
        && gate.local.is_some()
        && gate.refuses(tip)
    {
        let stores = (env.staging, env.remote, inventory);
        let read = (committed, page_size);
        match identity::older_by_counter(env.wal, reader, read, env.db, stores, tip).await? {
            ByCounter::Older => {
                recovered = Recovered::Stop(StopCause::OtherWriter);
                refused_through = Some(tip);
            }
            ByCounter::NotOlder => {}
            ByCounter::Unknown => (env.notice)(&Event::CounterUncompared { tip }),
        }
    }
    // The reader reads the file as the boot goes, so a TRUNCATE checkpoint that lands during
    // the boot shows as frames gone from a file that is now shorter than the one the boot
    // statted first, and a commit that restarts the WAL after the boot read its header shows as
    // frames overwritten under that header: what a power loss leaves, with no power loss. The
    // boot judges the WAL again, and finds the file empty or in a new generation.
    if matches!(
        recovered,
        Recovered::Snapshot {
            cause: SnapshotCause::LocalRewound { .. },
            ..
        }
    ) && wal_moved(&mut *env.wal, len, judged)?
    {
        return Err(Fault::WalMoved.into());
    }
    Ok(Booted {
        newest_staged,
        recovered,
        page_size,
        refused_through,
    })
}

/// The page size the next file must have: the newest staged file's, unless
/// the replica holds a later transaction than that file (staging is behind
/// it, or a staging backup was put back) or the staged file names none; then
/// the replica's newest file's, since the next file goes on its prefix. A newest
/// staged file unusable as a position names nothing: it can never be
/// uploaded (it gets no witness), so its page size constrains no file.
async fn prefix_page_size<R: Remote>(
    newest_staged: Option<&NewestStagedFile>,
    confirmed: Option<Txid>,
    remote: &R,
) -> Result<Option<PageSize>, Fault> {
    let staged = match newest_staged {
        Some(NewestStagedFile::Readable { page_size, .. }) => Some(*page_size),
        Some(NewestStagedFile::Unreadable { .. }) | None => None,
    };
    let behind = confirmed > newest_staged.map(NewestStagedFile::txid);
    if confirmed.is_some() && (behind || staged.is_none()) {
        return Ok(replica_page_size(remote).await?.or(staged));
    }
    Ok(staged)
}

/// Headers a boot reads, newest file first, for the replica's page size before it calls the
/// replica corrupt.
pub(super) const PAGE_SIZE_HEADERS: usize = 8;

/// The page size in the header of the replica's newest file whose header decodes; `None`
/// when the replica is empty. Every file of a prefix has one page size, so any header answers
/// for all of them. A header that does not decode (a rotten object, or a read that returned
/// other bytes) says nothing, so the next newest file is read; when none of the newest
/// [`PAGE_SIZE_HEADERS`] decodes, the replica is corrupt as far as a boot can tell. Taking no
/// answer for no constraint let a boot snapshot a new page size onto the prefix.
async fn replica_page_size<R: Remote>(remote: &R) -> Result<Option<PageSize>, Fault> {
    let inventory = Inventory::load(remote)
        .await
        .map_err(|err| inventory_fault::<R>(&err))?;
    let mut files: Vec<&FileInfo> = inventory.files().iter().collect();
    if files.is_empty() {
        return Ok(None);
    }
    files.sort_by_key(|file| std::cmp::Reverse(file.key.range().max()));
    for file in files.into_iter().take(PAGE_SIZE_HEADERS) {
        if let Some(header) = read_header(remote, &file.key, R::fault).await? {
            return Ok(Some(header.page_size()));
        }
    }
    Err(Fault::RemoteCorrupt)
}

/// The course a boot takes from where recovery left it, the snapshot cause the
/// boot found, and an operator's request made before it.
pub(super) fn boot_course(
    from: Result<Position, SnapshotCause>,
    cause: Option<SnapshotCause>,
    asked: Option<SnapshotCause>,
    staged: Option<Txid>,
    cap: Cap,
) -> Course {
    // A snapshot the boot needs answers an operator's request made before
    // it: every cause a boot finds clears the table of page checksums
    // (`snapshot_clears`), which a requested snapshot alone would trust.
    debug_assert!(cause.as_ref().is_none_or(snapshot_clears), "{cause:?}");
    let pending = cause.or(asked);
    match (from, pending) {
        (Ok(position), snapshot) => Course::At {
            position,
            tail: Tail::Synced,
            snapshot,
            // A snapshot stages its own file, and the debt with it.
            cap: if snapshot.is_some() {
                Cap::Settled
            } else {
                cap
            },
        },
        (Err(found), pending) => Course::Snapshot {
            staged,
            cause: pending.unwrap_or(found),
        },
    }
}

/// The boot's recovery proved the staged position: the engine continues from it.
pub(super) fn boot_continues(position: Position) -> Result<Position, SnapshotCause> {
    Ok(position)
}

/// Why a boot's first sync is a snapshot.
///
/// Staged files that diverged from the replica's newest file are a snapshot
/// whatever the WAL says: the replica holds other content under that
/// transaction, and the next file must go above it. A staged file deleted as
/// unreadable, or one the WAL did not vouch for (`refused`), is staged again
/// from the WAL when recovery continues: recovery judged the newest file left
/// against the live WAL, so the WAL holds every frame after it. A deleted
/// file the replica already holds leaves staging behind the replica, which
/// recovery answers with a snapshot (`BehindRemote`), so continuing never
/// stages new content under a transaction the replica shows. When recovery
/// cannot continue, the snapshot is named for what it replaces.
pub(super) const fn boot_cause(
    dropped: Dropped,
    refused: Option<Txid>,
    recovered: Option<SnapshotCause>,
) -> Option<SnapshotCause> {
    match (dropped, refused, recovered) {
        (Dropped::Diverged(_), _, _) | (Dropped::Unreadable(_), _, Some(_)) => {
            Some(SnapshotCause::NewestStagedFileUnreadable)
        }
        (Dropped::Nothing, Some(from), Some(_)) => Some(SnapshotCause::StagedUnverified { from }),
        (Dropped::Unreadable(_) | Dropped::Nothing, _, recovered) => recovered,
    }
}

/// A recovery verdict as the step to run, or as what ends the tick.
pub(super) const fn step_of(recovered: Recovered) -> Result<Step, Stepped> {
    match recovered {
        Recovered::Continue(position) => Ok(Step::Incremental(position)),
        Recovered::WalRestarted(position) => Ok(Step::NewGeneration(position)),
        Recovered::Snapshot { cause, .. } => Err(Stepped::Resnapshot(cause)),
        Recovered::Stop(cause) => Err(Stepped::Stop(cause)),
    }
}

/// Names, through `notice`, the input a failed merge could not take: another writer's file put
/// over one of this process's ([`Event::Replaced`]) or one that could not be merged
/// ([`Event::CorruptInput`]), so the log says which before the tick reports the fault.
pub(super) fn notice_refused_input(notice: &mut dyn FnMut(&Event), outcome: &Outcome) {
    if let Outcome::Failed(MaintainError::Compact(CompactError::InputReplaced {
        key,
        put,
        listed,
    })) = outcome
    {
        notice(&Event::Replaced {
            key: *key,
            put: *put,
            listed: *listed,
        });
    }
    if let Outcome::Failed(MaintainError::Compact(CompactError::Input { key, .. })) = outcome {
        notice(&Event::CorruptInput { key: *key });
    }
}

impl Actor {
    /// A boot that could not finish: a fault, or a takeover it needs durable
    /// before it drops staged files.
    fn boot_step(&mut self, step: BootStep, took: Duration, now: Timestamp) -> Tick {
        match step {
            BootStep::Fault(fault) => self.boot_failed(fault, took, now),
            BootStep::Vouch(record) => self.want_takeover(self.boot_task(), record, now),
            BootStep::Refused(through) => {
                self.kept.refused_through = Some(through);
                self.verdict(self.boot_task(), StopCause::OtherWriter, now)
            }
            BootStep::Checking(tip) => self.ran(Event::CheckingIdentity { tip }, now),
        }
    }

    /// A boot about to snapshot because one read of the newest staged file disagreed with
    /// what the file is (it did not verify, or its last page is not the WAL's) reads it once
    /// more first: one failed read says nothing, as for the sweep (`boot_listing`). The file
    /// becomes the suspect and the boot fails with `StagedLost`; the next boot that reads the
    /// same answer snapshots. `doubted` is the suspect this boot began with.
    fn doubt_newest_read(
        &mut self,
        doubted: Option<FileKey>,
        newest: Option<&NewestStagedFile>,
        recovered: &Recovered,
        took: Duration,
        now: Timestamp,
    ) -> Option<Tick> {
        let read_disagreed = matches!(
            recovered,
            Recovered::Snapshot {
                cause: SnapshotCause::NewestStagedFileUnreadable | SnapshotCause::LastPageMismatch,
                ..
            }
        );
        let key = FileKey::staged(newest?.txid());
        if !read_disagreed || doubted == Some(key) {
            return None;
        }
        self.kept.suspect_staged = Some(key);
        Some(self.boot_failed(Fault::StagedLost, took, now))
    }

    /// A boot step failed: the boot ends and is retried. The attempt is a sync step that
    /// failed, as Go counts the `init` its sync runs first (`db.go:1360-1376`, `db.go:1210`),
    /// which is where a store that refuses the credentials or cannot be reached shows in
    /// `litestream_sync_error_count`; Go's later upload failures are only logged. `took` is the
    /// attempt's time on the engine's clock.
    fn boot_failed(&mut self, fault: Fault, took: Duration, now: Timestamp) -> Tick {
        self.kept.work.sync_step(Some(fault), took, None, None);
        self.fault(self.boot_task(), fault, now)
    }

    /// One unit of an engine that has not booted. A local course's own work (`local`) comes
    /// first, as the WAL step does in `run`, and a boot attempt whose task may run goes ahead
    /// of it once [`state::FAIR_SHARE`] ticks in a row ended in that work, as an upload does
    /// (`owed_upload`): an application that never stops writing does not keep the engine from
    /// seeing the store answer.
    pub(super) async fn boot<W: WalSource, P: PageSource, C: Checkpointer, L: Local, R: Remote>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Tick {
        let ready = self.kept.tasks.ready(self.boot_task(), now);
        let owed = ready && self.engine.syncs_ahead >= state::FAIR_SHARE;
        if !owed && let Some(tick) = self.local_unit(env, now).await {
            return self.passed_over_uploads(tick);
        }
        if !ready {
            return self.ran(Event::Idle, now);
        }
        // The identity check's restore reads on a tick's bytes at a time, and the boot runs
        // again once it is whole (`docs/decisions/D267.md`).
        if let Some(check) = self.engine.identity.take_if(|check| check.going()) {
            let (tip, began) = (check.tip(), env.clock.now());
            let budget = self.kept.cfg.upload.bytes_per_tick.get();
            return match check.step(env.remote, budget).await {
                Ok(check) => {
                    self.engine.identity = Some(check);
                    self.ran(Event::CheckingIdentity { tip }, now)
                }
                Err(fault) => {
                    let took = env.clock.now().saturating_duration_since(began);
                    self.boot_failed(fault, took, now)
                }
            };
        }
        let tick = self.boot_attempt(env, now).await;
        self.keep_local(env, tick, now).await
    }

    /// Lists the replica, checks the pending staged files
    /// (`crate::witness`), reads the newest staged file left and
    /// recovers (in that order). A failure anywhere boots again from the start.
    async fn boot_attempt<W: WalSource, P: PageSource, C: Checkpointer, L: Local, R: Remote>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Tick {
        let clock = env.clock;
        let began = clock.now();
        let took = || clock.now().saturating_duration_since(began);
        let takeover = self.boot_takeover();
        let doubted = self.kept.suspect_staged;
        // Nothing is in flight before a boot; the boot's drops of staged files ask all the same.
        self.end_sliced().await;
        let mut in_flight = std::mem::take(&mut self.engine.in_flight);
        let unsent = in_flight.stop().await;
        // The witness record is read again at every boot: what its file holds is the record. A
        // meta directory without one (an older engine's, or a new one) gets it here, empty.
        let capacity = self.kept.cfg.maintenance.witness_capacity();
        let record = match RecordLog::open(&mut *env.record, capacity, now) {
            Ok((record, _opened)) => record,
            Err(fault) => return self.boot_failed(fault, took(), now),
        };
        let mut listed = match self.boot_listed(env, takeover, &unsent).await {
            Ok(listed) => listed,
            Err(step) => {
                let tick = self.boot_step(step, took(), now);
                return self.or_local(env, tick, now).await;
            }
        };
        // After the listing: it may have ended a local course, whose attempts wait elsewhere.
        let task = self.boot_task();
        let empty = std::mem::take(&mut listed.empty);
        let (gate, bridge) = (listed.gate, listed.bridge);
        let suspect = &mut self.kept.suspect_staged;
        let checks = (
            &mut self.engine.identity,
            self.kept.cfg.upload.bytes_per_tick.get(),
        );
        let Judged {
            staged:
                BootStaged {
                    upload,
                    dropped,
                    refused,
                    tokens,
                    seeding,
                    scanned: _,
                },
            booted:
                Booted {
                    newest_staged,
                    recovered,
                    page_size,
                    refused_through,
                },
        } = match boot_judge(env, listed, (suspect, checks), &unsent).await {
            Ok(found) => found,
            Err(step) => return self.boot_step(step, took(), now),
        };
        // A refusal or a drop the sweep and the staged-file check already proved explains the
        // snapshot; only a verdict resting on the newest staged file's one read is doubted.
        let proven = refused.is_some() || !matches!(dropped, Dropped::Nothing);
        if let Some(tick) = (!proven)
            .then(|| {
                self.doubt_newest_read(doubted, newest_staged.as_ref(), &recovered, took(), now)
            })
            .flatten()
        {
            return tick;
        }
        let from = match recovered {
            Recovered::Continue(at) | Recovered::WalRestarted(at) => boot_continues(at),
            Recovered::Snapshot { cause, .. } => Err(cause),
            Recovered::Stop(cause) => {
                self.kept.refused_through = refused_through;
                return self.verdict(task, cause, now);
            }
        };
        let cause = boot_cause(dropped, refused, from.err());
        let staged = newest_staged.map(|newest_staged| newest_staged.txid());
        // A bridge the boot continues from is owed its cap.
        let cap = if bridge && refused.is_none() && matches!(dropped, Dropped::Nothing) {
            Cap::Owed
        } else {
            Cap::Settled
        };
        let course = boot_course(from, cause, self.kept.asked(), staged, cap);
        let (pages, quiet) = match boot_seed(env.remote, &course, upload.confirmed(), seeding).await
        {
            Ok(seeded) => seeded,
            Err(fault) => return self.boot_failed(fault, took(), now),
        };
        self.quiet_at_boot(quiet);
        let doubt = gate.doubt(upload.confirmed());
        // Every step succeeded: the engine is assigned whole.
        self.engine = Engine {
            reach: ReplicaReach::booted(upload, doubt, gate.held()),
            course,
            page_size,
            pages,
            checkpoint: CheckpointState::boot(now),
            witnesses: tokens.into_iter().collect(),
            maintain: state::Maintain {
                empty,
                ..state::Maintain::default()
            },
            record: Some(record),
            ..Engine::fresh()
        };
        // The suspect, the pass's or the newest file's, stood until a boot judged it: a boot cut
        // short (an identity check over several ticks, a takeover to record) reads it again.
        self.kept.suspect_staged = None;
        // The boot listing found nothing to confirm: maintenance plans its first job from what
        // this engine puts, not from listing again what the boot just listed.
        if self.engine.reach.confirmed().is_none() {
            self.engine.maintain.remembered.begin_first_start();
        }
        self.kept.tasks.get_mut(task).succeed();
        self.ran(Event::Booted { cause }, now)
    }
}
