use std::future::Future;
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use lsr_ltx::{PageNo, PageSize, ReadDecoder, TxidRange};
use lsr_wal::Salts;

use super::*;
use crate::conformance::block_on;
use crate::env::FakeClock;
use crate::layout::CreatedAt;
use crate::layout::{FileKey, Level};
use crate::maintain::RetentionMode;
use crate::mem::MemStore;
use crate::plan::RestoreTarget;
use crate::restore::{MemSink, restore};
use crate::source::{CheckpointCall, FakeCheckpointer, FakeDb, FakeWal, SourceError, SourceOp};
use crate::store::WriteMode;
use crate::store::{Flight, Listing, PageLimit, ReadLen, Rest, StoreError, StoreOp, Upload};

mod after_delete;
mod ahead;
mod older_copy;
mod steady;

const PS: PageSize = PageSize::MIN;
const T0: i64 = 1_000_000;

fn pg(n: u32) -> PageNo {
    PageNo::new(n, PS).unwrap()
}

fn nz(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}

fn ts(n: i64) -> Timestamp {
    Timestamp::from_unix_millis(n)
}

/// A key, which of its reads from the start (counting from 1), and the bytes that read returns.
type OtherBytes = (FileKey, usize, Vec<u8>);

/// What a call costs at an object store: the request it would send.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Request {
    List,
    /// A read of an object's bytes, whole or ranged.
    Get,
    /// A read of an object's created-at time alone.
    Head,
    Put,
    Delete,
}

/// An upload to a [`Counting`] store: the wrapped store's, with the answer a commit gives.
struct CountingUpload {
    inner: <MemStore as ObjectStore>::Upload,
    /// The created-at time a commit answers with as exact, if the store does that.
    created: Option<Timestamp>,
    /// What the next questions about the upload's parts are answered, in order.
    flights: Arc<std::sync::Mutex<std::collections::VecDeque<Flight>>>,
    /// The upload's key, and where a commit records it as the store's newest file.
    key: FileKey,
    newest: Arc<std::sync::Mutex<Option<FileKey>>>,
    /// The store a commit deletes its object from at once, when it does.
    drops: Option<MemStore>,
    /// The store's `cuts_at_commit` and `cut_off`: when the first is set, the commit fails
    /// unpublished and cuts the store off.
    cuts: (Arc<AtomicBool>, Arc<AtomicBool>),
}

impl CountingUpload {
    fn answer(created: Option<Timestamp>, info: FileInfo) -> FileInfo {
        match created {
            Some(at) => FileInfo {
                listed: crate::layout::ListedTime::Created(CreatedAt::metadata(at)),
                ..info
            },
            None => info,
        }
    }
}

impl Upload for CountingUpload {
    fn write(&mut self, chunk: &[u8]) -> impl Future<Output = Result<(), StoreError>> + Send {
        self.inner.write(chunk)
    }

    fn write_from(
        &mut self,
        chunk: &[u8],
        again: &dyn crate::store::Reread,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        self.inner.write_from(chunk, again)
    }

    fn flight(&mut self, _rest: Rest) -> impl Future<Output = Result<Flight, StoreError>> + Send {
        let flight = self.flights.lock().unwrap().pop_front();
        async move { Ok(flight.unwrap_or(Flight::Idle)) }
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        let (cuts, cut_off) = &self.cuts;
        if cuts.swap(false, Ordering::SeqCst) {
            cut_off.store(true, Ordering::SeqCst);
            self.inner.abort().await?;
            return Err(StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::ConnectionReset,
            });
        }
        let info = self.inner.commit().await?;
        *self.newest.lock().unwrap() = Some(self.key);
        if let Some(store) = self.drops {
            store.delete(&[self.key]).await?;
        }
        Ok(Self::answer(self.created, info))
    }

    fn abort(self) -> impl Future<Output = Result<(), StoreError>> + Send {
        self.inner.abort()
    }
}

/// A store that counts every call it is asked to make.
#[derive(Clone, Debug, Default)]
struct Counting {
    inner: MemStore,
    calls: Arc<AtomicU32>,
    /// Every call in order, as the request it would send and the level it names.
    requests: Arc<std::sync::Mutex<Vec<(Request, Level)>>>,
    /// A committed upload answers with the exact created-at time it stored, as S3's does,
    /// whatever a listing would say.
    commit_says_created: bool,
    /// The listing calls among them.
    lists: Arc<AtomicU32>,
    /// The file entries those listings returned, summed.
    listed: Arc<AtomicU64>,
    /// Every listing call in order: the level and the key it lists after, if any.
    list_log: Arc<std::sync::Mutex<Vec<ListCall>>>,
    reads: Arc<std::sync::Mutex<Vec<FileKey>>>,
    /// Every read in order, from any offset: the key, the offset and how many bytes it returned.
    read_log: Arc<std::sync::Mutex<Vec<(FileKey, u64, u64)>>>,
    /// The bytes every read returned, summed.
    read_bytes: Arc<AtomicU64>,
    deletes: Arc<std::sync::Mutex<Vec<FileKey>>>,
    /// When non-zero, the most keys one listing page returns: a store may
    /// return fewer than the limit.
    page_cap: Arc<AtomicU32>,
    /// A WAL whose read-lock hold the next upload begun moves, as a checkpoint
    /// by another connection would mid-step.
    moves_epoch: Arc<std::sync::Mutex<Option<FakeWal>>>,
    /// A WAL whose epoch the next read that finds a key above level 0 moves:
    /// a checkpoint by another connection that lands while a restore reads the
    /// replica's compacted files (a boot's probes above level 0 find nothing).
    moves_epoch_on_read: Arc<std::sync::Mutex<Option<FakeWal>>>,
    /// A WAL the application commits a transaction to (page 1 filled with the byte)
    /// as the next upload begins: a commit that lands after a sync step read
    /// the committed end.
    commits_on_upload: Arc<std::sync::Mutex<Option<(FakeWal, u8)>>>,
    /// While set, every upload begun is refused as a dropped connection: a replica that
    /// keeps the engine's staged files from leaving.
    refuse_uploads: Arc<AtomicBool>,
    /// Uploads that may begin before every later one is refused, as `refuse_uploads` does.
    uploads_before_refusal: Arc<std::sync::Mutex<Option<u32>>>,
    /// While set, every upload begun moves this clock on by the duration first: a call that
    /// hangs until the store client's deadline.
    hangs_uploads: Arc<std::sync::Mutex<Option<Hang>>>,
    /// Keys whose next read returns its bytes with the middle one flipped,
    /// the stored bytes untouched: one bad read.
    flip_next_read: Arc<std::sync::Mutex<Vec<FileKey>>>,
    /// A key, which of its reads from the start (counting from 1), and the
    /// bytes that read returns instead of the stored ones: one read that
    /// answered with another valid file, the stored bytes untouched.
    other_bytes_on_read: Arc<std::sync::Mutex<Option<OtherBytes>>>,
    /// Files every listing shows that the store does not hold, as a listing
    /// that lags a delete does.
    ghosts: Arc<std::sync::Mutex<Vec<FileInfo>>>,
    /// Keys every listing leaves out though the store holds them, as a
    /// listing that lags a write does.
    hidden: Arc<std::sync::Mutex<Vec<FileKey>>>,
    /// While set, every listing leaves out the file committed last, as a listing that lags
    /// each new write does.
    hides_newest: Arc<AtomicBool>,
    /// The key of the upload committed last.
    newest: Arc<std::sync::Mutex<Option<FileKey>>>,
    /// While set, every committed upload is deleted at once, as a job that keeps removing the
    /// replica's newest file does.
    drops_newest: Arc<AtomicBool>,
    /// When non-zero, the most calls the store takes before the test fails: an engine that
    /// spins on the store ends the test instead of hanging it.
    request_cap: Arc<AtomicU32>,
    /// What every `remove_scratch` answers instead of sweeping, while set: a store that
    /// refuses the boot's first call.
    scratch_error: Arc<std::sync::Mutex<Option<StoreError>>>,
    /// `remove_scratch` calls made.
    scratch_calls: Arc<AtomicU32>,
    /// What an upload's next questions about its parts are answered, in order; with none
    /// left, that no part is in flight.
    flights: Arc<std::sync::Mutex<std::collections::VecDeque<Flight>>>,
    /// While set, every call fails as a dropped connection and reaches nothing: a host cut off
    /// from the store, whose calls all fail until it reaches the store again.
    cut_off: Arc<AtomicBool>,
    /// While set, the next commit fails as a dropped connection before it publishes, and the
    /// store is cut off from then on: a host that lost the store in the middle of a put.
    cuts_at_commit: Arc<AtomicBool>,
    /// Deletes that go through before the next one fails, once: a drop of several files that
    /// loses the store after it deleted some of them.
    deletes_before_failure: Arc<std::sync::Mutex<Option<u32>>>,
}

/// A listing call: the level it lists and the key it lists after, if any.
type ListCall = (Level, Option<TxidRange>);

/// The clock a hanging call moves on, and by how much.
type Hang = (Arc<FakeClock>, Duration);

/// Store calls made so far, on staging and on the replica.
fn store_calls(rig: &Rig) -> u32 {
    rig.staging.calls().saturating_add(rig.remote.calls())
}

/// Bytes the job part-way has handed to the replica.
fn handed(actor: &Actor) -> Option<u64> {
    actor.engine.slicing().map(|sliced| sliced.handoff().sent)
}

impl Counting {
    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }

    fn count(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    /// Records the call; the error it fails with, when the store is cut off.
    fn request(&self, request: Request, level: Level) -> Option<StoreError> {
        self.count();
        let cap = self.request_cap.load(Ordering::SeqCst);
        assert!(
            cap == 0 || self.calls() <= cap,
            "more than {cap} requests: an engine that spins on the store"
        );
        self.requests.lock().unwrap().push((request, level));
        let op = match request {
            Request::List => StoreOp::List,
            Request::Get | Request::Head => StoreOp::Read,
            Request::Put => StoreOp::Upload,
            Request::Delete => StoreOp::Delete,
        };
        self.cut_off
            .load(Ordering::SeqCst)
            .then_some(StoreError::Transient {
                op,
                kind: ErrorKind::ConnectionReset,
            })
    }

    /// How many requests of each kind and level were made from the `from`th on.
    fn requests_from(&self, from: usize) -> std::collections::BTreeMap<(Request, u8), usize> {
        let mut tally = std::collections::BTreeMap::new();
        for (request, level) in self.requests.lock().unwrap().iter().skip(from) {
            let count: &mut usize = tally.entry((*request, level.get())).or_default();
            *count = count.saturating_add(1);
        }
        tally
    }

    fn requests_made(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn lists(&self) -> u32 {
        self.lists.load(Ordering::SeqCst)
    }

    fn listed(&self) -> u64 {
        self.listed.load(Ordering::SeqCst)
    }

    /// The listing calls from the `from`th on, as [`Counting::list_log`] keeps them.
    fn lists_from(&self, from: usize) -> Vec<ListCall> {
        self.list_log
            .lock()
            .unwrap()
            .iter()
            .skip(from)
            .copied()
            .collect()
    }

    fn lists_made(&self) -> usize {
        self.list_log.lock().unwrap().len()
    }

    /// How often `key`'s bytes were read from their start.
    fn reads_of(&self, key: &FileKey) -> usize {
        let reads = self.reads.lock().unwrap();
        reads.iter().filter(|read| *read == key).count()
    }

    /// Every read of `key`'s bytes from the `from`th read on, as its offset and length.
    fn reads_from(&self, key: &FileKey, from: usize) -> Vec<(u64, u64)> {
        let log = self.read_log.lock().unwrap();
        log.iter()
            .skip(from)
            .filter(|(read, ..)| read == key)
            .map(|(_, offset, len)| (*offset, *len))
            .collect()
    }

    /// How many reads were made so far, of any key.
    fn reads_made(&self) -> usize {
        self.read_log.lock().unwrap().len()
    }

    fn read_bytes(&self) -> u64 {
        self.read_bytes.load(Ordering::SeqCst)
    }

    /// The next read of `key` returns one byte flipped.
    fn flip_next_read(&self, key: FileKey) {
        self.flip_next_read.lock().unwrap().push(key);
    }

    /// The `nth` read of `key` from its start returns `bytes`.
    fn other_bytes_on_read(&self, key: FileKey, nth: usize, bytes: Vec<u8>) {
        *self.other_bytes_on_read.lock().unwrap() = Some((key, nth, bytes));
    }

    fn deleted(&self) -> Vec<FileKey> {
        self.deletes.lock().unwrap().clone()
    }
}

impl ObjectStore for Counting {
    type Upload = CountingUpload;

    fn free_bytes(&self) -> Option<u64> {
        self.inner.free_bytes()
    }

    /// Forwards to the store it wraps, unless a test made it fail.
    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.scratch_calls.fetch_add(1, Ordering::SeqCst);
        let error = self.scratch_error.lock().unwrap().clone();
        match error {
            Some(err) => Err(err),
            None => self.inner.remove_scratch().await,
        }
    }

    fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> impl Future<Output = Result<Listing, StoreError>> + Send {
        let cut = self.request(Request::List, level);
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.list_log.lock().unwrap().push((level, after));
        let cap = self.page_cap.load(Ordering::SeqCst);
        let limit = u16::try_from(cap)
            .ok()
            .and_then(PageLimit::new)
            .filter(|cap| cap.get() < limit.get())
            .unwrap_or(limit);
        let ghosts: Vec<FileInfo> = self
            .ghosts
            .lock()
            .unwrap()
            .iter()
            .filter(|info| {
                info.key.level() == level && after.is_none_or(|a| info.key.range().min() > a.max())
            })
            .copied()
            .collect();
        let mut hidden = self.hidden.lock().unwrap().clone();
        if self.hides_newest.load(Ordering::SeqCst) {
            hidden.extend(*self.newest.lock().unwrap());
        }
        let inner = self.inner.clone();
        let entries = self.listed.clone();
        async move {
            if let Some(err) = cut {
                return Err(err);
            }
            let mut page = inner.list(level, after, limit).await?;
            entries.fetch_add(
                u64::try_from(page.files.len()).unwrap_or(u64::MAX),
                Ordering::SeqCst,
            );
            page.files.retain(|info| !hidden.contains(&info.key));
            if page.next.is_none() {
                page.files.extend(ghosts);
                page.files.sort_by_key(|info| info.key);
            }
            Ok(page)
        }
    }

    fn read(
        &self,
        key: &FileKey,
        offset: u64,
        len: ReadLen,
    ) -> impl Future<Output = Result<Vec<u8>, StoreError>> + Send {
        let cut = self.request(Request::Get, key.level());
        let moves = (key.level() != Level::ZERO).then(|| self.moves_epoch_on_read.clone());
        if offset == 0 {
            self.reads.lock().unwrap().push(*key);
        }
        let flip = {
            let mut pending = self.flip_next_read.lock().unwrap();
            let at = pending.iter().position(|k| k == key);
            at.map(|at| pending.remove(at)).is_some()
        };
        let other = {
            let nth = self.reads_of(key);
            let mut planted = self.other_bytes_on_read.lock().unwrap();
            match planted.as_ref() {
                Some((at, n, _)) if offset == 0 && at == key && *n == nth => {
                    planted.take().map(|(_, _, bytes)| bytes)
                }
                Some(_) | None => None,
            }
        };
        let inner = self.inner.clone();
        let tally = self.read_bytes.clone();
        let (log, logged) = (Arc::clone(&self.read_log), *key);
        async move {
            if let Some(err) = cut {
                return Err(err);
            }
            let mut bytes = inner.read(&logged, offset, len).await?;
            let got = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            tally.fetch_add(got, Ordering::SeqCst);
            log.lock().unwrap().push((logged, offset, got));
            if let Some(wal) = moves.and_then(|armed| armed.lock().unwrap().take()) {
                wal.set_epoch(wal.epoch().next());
            }
            if let Some(other) = other {
                bytes = other;
            }
            let middle = bytes.len() / 2;
            if flip && let Some(byte) = bytes.get_mut(middle) {
                *byte ^= 0x01;
            }
            Ok(bytes)
        }
    }

    fn created_at(
        &self,
        file: &FileInfo,
    ) -> impl Future<Output = Result<CreatedAt, StoreError>> + Send {
        let cut = self.request(Request::Head, file.key.level());
        let (inner, file) = (self.inner.clone(), *file);
        async move {
            if let Some(err) = cut {
                return Err(err);
            }
            inner.created_at(&file).await
        }
    }

    fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> impl Future<Output = Result<(Vec<u8>, CreatedAt), StoreError>> + Send {
        let cut = self.request(Request::Get, file.key.level());
        self.reads.lock().unwrap().push(file.key);
        let (inner, file) = (self.inner.clone(), *file);
        let tally = self.read_bytes.clone();
        let (log, logged) = (Arc::clone(&self.read_log), file.key);
        async move {
            if let Some(err) = cut {
                return Err(err);
            }
            let (bytes, created_at) = inner.read_with_created_at(&file, len).await?;
            let got = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            tally.fetch_add(got, Ordering::SeqCst);
            log.lock().unwrap().push((logged, 0, got));
            Ok((bytes, created_at))
        }
    }

    fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> impl Future<Output = Result<Self::Upload, StoreError>> + Send {
        let cut = self.request(Request::Put, key.level());
        if let Some(wal) = self.moves_epoch.lock().unwrap().take() {
            wal.set_epoch(wal.epoch().next());
        }
        if let Some((wal, n)) = self.commits_on_upload.lock().unwrap().take() {
            wal.append_tx(&[(pg(1), vec![n; PS.bytes()])], nz(3));
        }
        if let Some((clock, by)) = self.hangs_uploads.lock().unwrap().as_ref() {
            clock.advance(*by);
        }
        let refused = self.refuse_uploads.load(Ordering::SeqCst) || {
            let mut left = self.uploads_before_refusal.lock().unwrap();
            match left.as_mut() {
                Some(0) => true,
                Some(n) => {
                    *n = n.saturating_sub(1);
                    false
                }
                None => false,
            }
        };
        let inner = self.inner.clone();
        let created = self.commit_says_created.then_some(created_at);
        let flights = Arc::clone(&self.flights);
        let (key, newest) = (*key, Arc::clone(&self.newest));
        let cuts = (Arc::clone(&self.cuts_at_commit), Arc::clone(&self.cut_off));
        let drops = self
            .drops_newest
            .load(Ordering::SeqCst)
            .then(|| self.inner.clone());
        async move {
            if let Some(err) = cut {
                return Err(err);
            }
            if refused {
                return Err(StoreError::Transient {
                    op: StoreOp::Upload,
                    kind: ErrorKind::ConnectionReset,
                });
            }
            let inner = inner
                .begin_sized_upload(&key, created_at, mode, len)
                .await?;
            Ok(CountingUpload {
                inner,
                created,
                flights,
                key,
                newest,
                drops,
                cuts,
            })
        }
    }

    fn delete(&self, keys: &[FileKey]) -> impl Future<Output = Result<(), StoreError>> + Send {
        let cut = self.request(
            Request::Delete,
            keys.first().map_or(Level::ZERO, FileKey::level),
        );
        let failing = {
            let mut left = self.deletes_before_failure.lock().unwrap();
            let failing = *left == Some(0);
            *left = match *left {
                Some(0) | None => None,
                Some(n) => Some(n.saturating_sub(1)),
            };
            failing
        };
        let cut = cut.or(failing.then_some(transient(StoreOp::Delete)));
        let (inner, keys) = (self.inner.clone(), keys.to_vec());
        if cut.is_none() {
            self.deletes.lock().unwrap().extend_from_slice(&keys);
        }
        async move {
            if let Some(err) = cut {
                return Err(err);
            }
            inner.delete(&keys).await
        }
    }
}

struct Rig {
    wal: FakeWal,
    db: FakeDb,
    ck: FakeCheckpointer,
    staging: Counting,
    remote: Counting,
    /// The takeover record a driver would keep in the meta directory: what an
    /// actor asked for ([`Actor::takeover_wanted`]), handed back at once.
    takeover: Option<crate::TakeoverRecord>,
    /// Boots that said they compare the database with the replica before deciding
    /// ([`Event::CheckingIdentity`], told through [`Env::notice`]), each with the replica
    /// transaction it named.
    announced: Vec<Txid>,
    /// Whole-database copies that said they may not fit ([`Event::StagingShort`], told through
    /// [`Env::notice`]): the bytes the copy can take and the bytes free.
    short: Vec<(u64, u64)>,
    /// Files a listing showed at another length than this process put them
    /// ([`Event::Replaced`], told through [`Env::notice`]): the key, the length put and the
    /// length listed.
    replaced: Vec<(FileKey, u64, u64)>,
    /// Boots that kept their working folder and could not compare the replicator's counter
    /// ([`Event::CounterUncompared`], told through [`Env::notice`]): the tip each named.
    uncompared: Vec<Txid>,
}

impl Rig {
    fn new() -> Self {
        let wal = FakeWal::new(
            PS,
            Salts {
                salt1: 10,
                salt2: 20,
            },
        );
        let mut db = FakeDb::new(PS);
        db.set_page_count(3);
        for n in 1..=3 {
            db.write_page(pg(n), &vec![u8::try_from(n).unwrap(); PS.bytes()]);
        }
        db.link(&wal);
        let ck = FakeCheckpointer::new(wal.clone());
        let rig = Self {
            wal,
            db,
            ck,
            staging: Counting::default(),
            remote: Counting::default(),
            takeover: None,
            announced: Vec::new(),
            short: Vec::new(),
            replaced: Vec::new(),
            uncompared: Vec::new(),
        };
        rig.commit(1);
        rig
    }

    fn commit(&self, n: u8) {
        self.wal.append_tx(&[(pg(1), vec![n; PS.bytes()])], nz(3));
    }

    fn tick(&mut self, actor: &mut Actor, now: i64) -> Tick {
        let announced = &mut self.announced;
        let short = &mut self.short;
        let replaced = &mut self.replaced;
        let uncompared = &mut self.uncompared;
        let env = Env {
            wal: &mut self.wal,
            db: &mut self.db,
            ck: &mut self.ck,
            staging: &self.staging,
            remote: &self.remote,
            clock: &FakeClock::new(ts(now)),
            notice: &mut |event| {
                if let Event::CheckingIdentity { tip } = event {
                    announced.push(*tip);
                }
                if let Event::StagingShort { needed, free } = event {
                    short.push((*needed, *free));
                }
                if let Event::Replaced { key, put, listed } = event {
                    replaced.push((*key, *put, *listed));
                }
                if let Event::CounterUncompared { tip } = event {
                    uncompared.push(*tip);
                }
            },
        };
        let tick = block_on(actor.tick(env, ts(now)));
        // The rig is the driver: it keeps the takeover the actor asked for
        // and ticks on, as the replicator thread does, so a test sees the
        // tick that did the work.
        if let Tick::Ran {
            event: Event::TakeoverWanted(wanted),
            ..
        } = tick
        {
            let held = self.takeover.filter(|held| held.txid() > wanted.txid());
            self.takeover = Some(held.unwrap_or(wanted));
            actor.remember_takeover(wanted);
            return self.tick(actor, now);
        }
        tick
    }

    /// Ticks at `now` while the actor says it has work.
    fn settle(&mut self, actor: &mut Actor, now: i64) -> Vec<Tick> {
        let mut seen = Vec::new();
        for _ in 0..100 {
            let tick = self.tick(actor, now);
            let more = matches!(
                tick,
                Tick::Ran {
                    next: Next::Now,
                    ..
                }
            );
            seen.push(tick);
            if !more {
                return seen;
            }
        }
        panic!("never settled: {seen:?}");
    }

    /// Ticks, following the actor's own wake times, until it stops, drains,
    /// waits on the WAL, or `limit` ticks have run.
    fn follow(&mut self, actor: &mut Actor, mut now: i64, limit: usize) -> Vec<Tick> {
        let mut seen = Vec::new();
        for _ in 0..limit {
            let tick = self.tick(actor, now);
            let next = match &tick {
                Tick::Ran { next, .. } => *next,
                Tick::Stopped(_) | Tick::Drained { .. } | Tick::DeadlineReached(_) => {
                    Next::OnWalChange
                }
            };
            seen.push(tick);
            match next {
                Next::Now => {}
                Next::At(at) => now = now.max(at.unix_millis()),
                Next::OnWalChange => break,
            }
        }
        seen
    }

    fn io(&self) -> (u32, u32, usize) {
        (
            self.staging.calls(),
            self.remote.calls(),
            self.ck.calls().len(),
        )
    }

    fn files(store: &Counting, level: Level) -> Vec<FileInfo> {
        block_on(Inventory::load(&store.inner))
            .unwrap()
            .level(level)
            .to_vec()
    }
}

fn cfg() -> ActorConfig {
    ActorConfig {
        sync: SyncConfig::default(),
        sync_interval: Duration::ZERO,
        checkpoint: CheckpointConfig {
            interval: None,
            min_pages: None,
            truncate_pages: None,
        },
        upload: UploadConfig::default(),
        maintenance: Maintenance::go_default(),
        retry_interval: Duration::from_secs(1),
        shutdown_grace: Duration::from_secs(10),
    }
}

fn event(tick: &Tick) -> Option<&Event> {
    match tick {
        Tick::Ran { event, .. } => Some(event),
        Tick::Stopped(_) | Tick::Drained { .. } | Tick::DeadlineReached(_) => None,
    }
}

fn next_of(tick: &Tick) -> Option<Next> {
    match tick {
        Tick::Ran { next, .. } => Some(*next),
        Tick::Stopped(_) | Tick::Drained { .. } | Tick::DeadlineReached(_) => None,
    }
}

const fn transient(op: StoreOp) -> StoreError {
    StoreError::Transient {
        op,
        kind: ErrorKind::TimedOut,
    }
}

/// A booted actor with everything committed synced and uploaded.
fn caught_up() -> (Rig, Actor) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    (rig, actor)
}

/// Whether the job part-way sent the last slice: the one place the tests read the flag.
fn went_last(actor: &Actor) -> bool {
    actor.engine.job_went_last()
}

/// A restart whose staged copy of the replica's newest file matches it reads
/// the replica's copy once: equal sizes go straight to the byte compare, with
/// no separate verification read.
#[test]
fn a_restart_reads_a_matching_tail_once_from_each_side() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    let tail = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(2).unwrap()));
    let before = rig.remote.reads_of(&tail);
    let mut restarted = Actor::new(cfg());
    let boot = rig.tick(&mut restarted, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    assert_eq!(rig.remote.reads_of(&tail) - before, 1);
}

#[test]
fn boot_lists_then_recovers_then_uploads() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::FirstSync)
        })
    );
    assert!(rig.remote.calls() > 0, "boot lists the replica");
    assert!(Rig::files(&rig.remote, Level::ZERO).is_empty());
    assert_eq!(actor.phase(), Phase::Running);
    assert_eq!(
        event(&rig.tick(&mut actor, T0)),
        Some(&Event::Synced { files: 1 })
    );
    let upload = rig.tick(&mut actor, T0);
    assert!(
        matches!(event(&upload), Some(Event::Uploaded(Did::Put(_)))),
        "{upload:?}"
    );
    assert_eq!(Rig::files(&rig.remote, Level::ZERO).len(), 1);
}

/// An empty replica names no page size, so boot asks it nothing more: one
/// listing per level and no second pass.
#[test]
fn a_first_boot_lists_each_level_once() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.tick(&mut actor, T0);
    assert_eq!(rig.remote.calls(), u32::try_from(Level::ALL.len()).unwrap());
    assert_eq!(rig.remote.lists(), u32::try_from(Level::ALL.len()).unwrap());
}

/// An operator's request makes the next sync a snapshot although the WAL
/// has not moved.
#[test]
fn a_requested_snapshot_is_staged_on_a_quiet_wal() {
    let (mut rig, mut actor) = caught_up();
    let before = staged(&rig);
    assert_eq!(event(&rig.tick(&mut actor, T0 + 1)), Some(&Event::Idle));
    actor.request_snapshot();
    assert_eq!(
        event(&rig.tick(&mut actor, T0 + 1)),
        Some(&Event::Synced { files: 1 })
    );
    let after = staged(&rig);
    assert_eq!(after.len(), before.len() + 1, "{after:?}");
    // The request is spent: the next tick uploads, and nothing snapshots again.
    rig.settle(&mut actor, T0 + 1);
    assert_eq!(staged(&rig).last(), after.last());
}

#[test]
fn sync_precedes_checkpoint_same_tick() {
    let mut rig = Rig::new();
    let mut config = cfg();
    config.checkpoint.min_pages = Some(nz(1));
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    let staged = Rig::files(&rig.staging, Level::ZERO).len();
    let calls = rig.ck.calls().len();
    rig.commit(2);
    let tick = rig.tick(&mut actor, T0 + 1);
    assert!(
        matches!(event(&tick), Some(Event::Checkpointed { .. })),
        "{tick:?}"
    );
    assert!(rig.ck.calls().len() > calls);
    assert!(
        Rig::files(&rig.staging, Level::ZERO).len() > staged,
        "the new transaction is staged in the same tick, before the checkpoint"
    );
}

#[test]
fn maintenance_waits_for_idle_uploads() {
    let mut rig = Rig::new();
    let mut config = cfg();
    config.upload.files_per_tick = Some(nz(1));
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    for n in 2..5 {
        rig.commit(n);
        rig.tick(&mut actor, T0 + 1);
    }
    let seen = rig.settle(&mut actor, T0 + 2);
    let last_upload = seen
        .iter()
        .rposition(|t| matches!(event(t), Some(Event::Uploaded(_))))
        .unwrap();
    let first_maintain = seen
        .iter()
        .position(|t| matches!(event(t), Some(Event::Maintained { .. })))
        .unwrap();
    assert!(last_upload < first_maintain, "{seen:?}");
}

/// Files 2 to 5 uploaded above a level 1 that covers 1, then 6 to `last` staged at `at` and
/// not uploaded, and the process gone.
fn backlog(last: u8, at: i64) -> Rig {
    let (mut rig, mut actor) = caught_up();
    for n in 2..=5 {
        commit_and_settle(&mut rig, &mut actor, n, T0 + 1);
    }
    assert_eq!(level_one_max(&rig), None);
    // The replica refuses uploads meanwhile, so each commit is staged and stays there. A
    // tick that gave the refused uploads their turn stages two commits in the next file, so
    // the newest transaction can be below `last`.
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    for n in 6..=last {
        rig.commit(n);
        rig.tick(&mut actor, at);
    }
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    let backlog = staged(&rig).len();
    assert!(
        backlog > usize::from(last).saturating_sub(10),
        "{backlog} staged"
    );
    drop(actor);
    rig
}

/// [`backlog`]'s next process, one file per upload, ticked 14 times at `now`.
fn boot_on_backlog(rig: &mut Rig, now: i64) -> (Actor, Vec<Tick>) {
    let mut config = cfg();
    config.upload.files_per_tick = Some(nz(1));
    let mut actor = Actor::new(config);
    let seen = (0..14).map(|_| rig.tick(&mut actor, now)).collect();
    (actor, seen)
}

/// A boot with a backlog of staged files, as a process killed every few seconds leaves: its
/// uploads never go idle within its life, and maintenance must still get its share: a crash
/// loop must still compact, prune and delete.
#[test]
fn maintenance_gets_its_share_while_a_backlog_uploads() {
    let mut rig = backlog(30, T0 + 2);
    // A new level-1 window.
    let (actor, seen) = boot_on_backlog(&mut rig, T0 + 60_000);
    let compacted = seen.iter().position(|t| {
        matches!(
            event(t),
            Some(Event::Maintained {
                event: MaintainedEvent::Compacted(_),
                ..
            })
        )
    });
    assert!(
        compacted.is_some(),
        "no compaction in the first ticks: {seen:?}"
    );
    assert!(level_one_max(&rig) > Some(5), "{seen:?}");
    let uploads = seen
        .iter()
        .filter(|t| matches!(event(t), Some(Event::Uploaded(_))))
        .count();
    assert!(uploads >= 8, "uploads starved: {seen:?}");
    // Uploads still had work when maintenance ran.
    assert!(actor.replicated() < newest_staged(&rig));
}

/// A snapshot due while the backlog uploads waits for idle uploads, so its last
/// transaction is at most what was published; the compactions take the turns meanwhile.
#[test]
fn a_snapshot_due_during_a_backlog_waits_for_idle_uploads() {
    // Staged a day later, so once the levels have compacted them nothing is due before
    // the snapshot.
    let now = T0 + 25 * 3_600_000;
    let mut rig = backlog(80, now);
    let newest = newest_staged(&rig);
    let level9 = |rig: &Rig| -> Vec<u64> {
        Rig::files(&rig.remote, Level::SNAPSHOT)
            .iter()
            .map(|f| f.key.range().max().get())
            .collect()
    };
    let before = level9(&rig);
    let mut config = cfg();
    config.upload.files_per_tick = Some(nz(1));
    let mut actor = Actor::new(config);
    let now = now + 1;
    let mut seen = Vec::new();
    while actor.replicated() < newest {
        assert!(seen.len() < 400, "never caught up: {seen:?}");
        seen.push(rig.tick(&mut actor, now));
        assert_eq!(
            level9(&rig),
            before,
            "a snapshot while uploads were busy: {seen:?}"
        );
    }
    let compactions = seen
        .iter()
        .filter(|t| {
            matches!(
                event(t),
                Some(Event::Maintained {
                    event: MaintainedEvent::Compacted(_),
                    ..
                })
            )
        })
        .count();
    assert!(compactions > 0, "{seen:?}");
    // Once the snapshot waits, maintenance does not list again until uploads go idle: one
    // deferral, not one per fair turn.
    let waits = seen
        .iter()
        .filter(|t| {
            matches!(
                event(t),
                Some(Event::Maintained {
                    event: MaintainedEvent::Waiting { held: None },
                    ..
                })
            )
        })
        .count();
    assert_eq!(waits, 1, "{seen:?}");
    let after = rig.settle(&mut actor, now);
    let newest = level9(&rig).last().copied();
    assert!(
        newest > before.last().copied(),
        "never taken once idle: {after:?}"
    );
}

#[test]
fn snapshot_job_writes_level_9() {
    let (rig, _actor) = caught_up();
    let snapshots = Rig::files(&rig.remote, Level::SNAPSHOT);
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].key.level(), Level::SNAPSHOT);
}

#[test]
fn retry_backs_off_per_task() {
    let (mut rig, mut actor) = caught_up();
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    rig.commit(2);
    assert_eq!(
        event(&rig.tick(&mut actor, T0 + 10)),
        Some(&Event::Synced { files: 1 })
    );
    let first = rig.tick(&mut actor, T0 + 10);
    assert!(
        matches!(event(&first), Some(Event::Retrying { until, .. }) if *until == ts(T0 + 1_010))
    );
    // The prune of staged file 1 is not the upload task's to hold.
    let pruned = rig.settle(&mut actor, T0 + 10);
    assert_eq!(
        pruned.last().and_then(next_of),
        Some(Next::At(ts(T0 + 1_010)))
    );
    // The sync task does not wait on the upload task.
    rig.commit(3);
    assert_eq!(
        event(&rig.tick(&mut actor, T0 + 20)),
        Some(&Event::Synced { files: 1 })
    );
    let second = rig.tick(&mut actor, T0 + 1_010);
    assert!(
        matches!(event(&second), Some(Event::Retrying { until, .. }) if *until == ts(T0 + 3_010))
    );
    assert_eq!(next_of(&second), Some(Next::At(ts(T0 + 3_010))));
    let third = rig.tick(&mut actor, T0 + 3_010);
    assert!(
        matches!(event(&third), Some(Event::Uploaded(_))),
        "{third:?}"
    );
}

/// An upload tick that put files and then failed has not failed twice in a row: the store
/// answered the files before it, so the wait is the first failure's and not the doubled one a
/// backlog under a store that fails some requests would otherwise be held to for every tick.
#[test]
fn a_failure_after_progress_waits_as_a_first_failure() {
    let (mut rig, mut actor) = caught_up();
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    rig.commit(2);
    assert_eq!(
        event(&rig.tick(&mut actor, T0 + 10)),
        Some(&Event::Synced { files: 1 })
    );
    let first = rig.tick(&mut actor, T0 + 10);
    assert!(
        matches!(event(&first), Some(Event::Retrying { until, .. }) if *until == ts(T0 + 1_010)),
        "{first:?}"
    );
    for n in [3, 4] {
        rig.commit(n);
        rig.tick(&mut actor, T0 + 20);
    }
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    *rig.remote.uploads_before_refusal.lock().unwrap() = Some(1);
    let second = rig.tick(&mut actor, T0 + 1_010);
    assert!(
        matches!(event(&second), Some(Event::Retrying { until, .. }) if *until == ts(T0 + 2_010)),
        "{second:?}"
    );
    assert!(
        Rig::files(&rig.remote, Level::ZERO)
            .iter()
            .any(|info| info.key.range().max() >= Txid::new(2).unwrap()),
        "the tick put a file before it failed"
    );
}

#[test]
fn throttle_retry_after_honored() {
    let (mut rig, mut actor) = caught_up();
    // A hint longer than the 1 s backoff, then one shorter than the 2 s.
    for millis in [7_000, 500] {
        rig.remote
            .inner
            .inject_failure(StoreOp::Upload, throttled(StoreOp::Upload, millis));
    }
    rig.commit(2);
    rig.tick(&mut actor, T0 + 10);
    let tick = rig.tick(&mut actor, T0 + 10);
    let until = ts(T0 + 7_010);
    assert!(
        matches!(event(&tick), Some(Event::Retrying { until: u, .. }) if *u == until),
        "{tick:?}"
    );
    let pruned = rig.settle(&mut actor, T0 + 10);
    assert_eq!(pruned.last().and_then(next_of), Some(Next::At(until)));
    let second = next_retry(&mut rig, &mut actor, T0 + 7_010);
    assert_eq!(second, Some(ts(T0 + 9_010)), "the backoff, not the hint");
}

#[test]
fn stop_is_terminal() {
    let (mut rig, mut actor) = caught_up();
    let stop = Tick::Stopped(StopCause::OtherWriter);
    assert_eq!(
        actor.fault(Task::Upload, Fault::RemoteAheadOfLocal, ts(T0 + 10)),
        stop
    );
    let io = rig.io();
    rig.commit(3);
    for at in [T0 + 10, T0 + 100_000] {
        assert_eq!(rig.tick(&mut actor, at), stop);
    }
    assert_eq!(rig.io(), io, "a stopped actor does no I/O");
    assert_eq!(actor.phase(), Phase::Stopped(StopCause::OtherWriter));
}

fn big() -> PageSize {
    PageSize::new(1024).unwrap()
}

/// The application vacuums to `size` while the engine is down: a new WAL and
/// database file at that size, with one commit.
fn resize(rig: &mut Rig, size: PageSize) {
    let page = |n| PageNo::new(n, size).unwrap();
    rig.wal = FakeWal::new(
        size,
        Salts {
            salt1: 30,
            salt2: 40,
        },
    );
    rig.db = FakeDb::new(size);
    rig.db.set_page_count(3);
    for n in 1..=3 {
        rig.db.write_page(page(n), &vec![9; size.bytes()]);
    }
    rig.ck = FakeCheckpointer::new(rig.wal.clone());
    rig.wal
        .append_tx(&[(page(1), vec![9; size.bytes()])], nz(3));
}

/// Whether `tick` degrades a task by `cause`.
fn degraded_by(tick: &Tick, cause: DegradedCause) -> bool {
    matches!(event(tick), Some(Event::Degraded { cause: got, .. }) if *got == cause)
}

fn page_size_changed(tick: &Tick) -> bool {
    matches!(
        event(tick),
        Some(Event::Degraded { cause, .. })
            if *cause == DegradedCause::PageSizeChanged { was: PS, now: big() }
    )
}

/// Every key at every level of both stores.
fn everything(rig: &Rig) -> (Vec<FileInfo>, Vec<FileInfo>) {
    let all = |store: &Counting| {
        block_on(Inventory::load(&store.inner))
            .unwrap()
            .files()
            .to_vec()
    };
    (all(&rig.staging), all(&rig.remote))
}

/// Before the boot only the boot runs, and it waits on the sync task: a boot
/// that failed asks to run at the end of its wait, not at once.
#[test]
fn a_failed_boot_waits_without_spinning() {
    let (mut rig, _) = caught_up();
    rig.staging
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    let mut actor = Actor::new(cfg());
    let tick = rig.tick(&mut actor, T0 + 10);
    let Some(Event::Retrying { until, .. }) = event(&tick) else {
        panic!("{tick:?}");
    };
    assert_eq!(next_of(&tick), Some(Next::At(*until)), "{tick:?}");
}

#[test]
fn a_page_size_change_stops_at_boot_before_anything_is_staged() {
    let (mut rig, _) = caught_up();
    let before = everything(&rig);
    resize(&mut rig, big());
    let mut actor = Actor::new(cfg());
    assert!(page_size_changed(&rig.tick(&mut actor, T0 + 10)));
    assert_eq!(everything(&rig), before);
}

#[test]
fn with_staging_gone_the_replica_names_the_page_size() {
    let (mut rig, _) = caught_up();
    rig.staging = Counting::default();
    let before = everything(&rig);
    resize(&mut rig, big());
    let mut actor = Actor::new(cfg());
    assert!(page_size_changed(&rig.tick(&mut actor, T0 + 10)));
    assert_eq!(everything(&rig), before);
}

/// With staging gone and the replica's newest transaction held only above level 0, the boot
/// reads the page size from the replica's newest file. When that header did not decode (a
/// rotten object, or one read a proxy changed), the boot took no page size at all and
/// snapshotted the new size onto the prefix, where every restore past it then stops. Found by
/// a simulator hold whose reads lie (seed 0x13): any other file's header names the prefix's
/// page size, and with none readable the boot must not guess.
#[test]
fn a_newest_replica_header_that_does_not_decode_still_names_the_page_size() {
    let (mut rig, mut actor) = caught_up();
    rig.commit(2);
    rig.follow(&mut actor, T0 + 10, 50);
    // Every file ending at the newest transaction is junk, and its level-0 file is gone.
    let (_, files) = everything(&rig);
    let newest = files.iter().map(|f| f.key.range().max()).max().unwrap();
    block_on(async {
        for file in files.iter().filter(|f| f.key.range().max() == newest) {
            rig.remote.inner.delete(&[file.key]).await.unwrap();
            if file.key.level() == Level::ZERO {
                continue;
            }
            let mut up = rig
                .remote
                .inner
                .begin_upload(&file.key, ts(T0), WriteMode::Replace)
                .await
                .unwrap();
            up.write(&[0x5a; 200]).await.unwrap();
            up.commit().await.unwrap();
        }
    });
    rig.staging = Counting::default();
    let before = everything(&rig);
    resize(&mut rig, big());
    let mut actor = Actor::new(cfg());
    let ticks = rig.follow(&mut actor, T0 + 20, 50);
    assert!(
        ticks
            .iter()
            .all(|tick| !matches!(event(tick), Some(Event::Uploaded(_)))),
        "{ticks:?}"
    );
    assert!(ticks.last().is_some_and(page_size_changed), "{ticks:?}");
    assert_eq!(everything(&rig).1, before.1, "nothing reaches the replica");
}

/// Staging holds an older file at the new page size (a staging backup put
/// back) while the replica's newest transaction is later and at the old one.
/// The boot judged the page size by the staged file alone and snapshotted the
/// new size onto the replica's prefix: restores then stopped on the change
/// (seed 0xdc8).
#[test]
fn a_replica_ahead_of_staging_names_the_page_size() {
    let mut other = Rig::new();
    resize(&mut other, big());
    other.settle(&mut Actor::new(cfg()), T0);
    let (mut rig, mut actor) = caught_up();
    rig.commit(2);
    rig.commit(3);
    rig.follow(&mut actor, T0 + 10, 50);
    rig.staging = other.staging;
    let before = everything(&rig);
    resize(&mut rig, big());
    let mut actor = Actor::new(cfg());
    let ticks = rig.follow(&mut actor, T0 + 20, 50);
    assert!(ticks.last().is_some_and(page_size_changed), "{ticks:?}");
    assert_eq!(everything(&rig).1, before.1, "nothing reaches the replica");
}

/// An upload's commit is ambiguous, and before the listing that follows a
/// verifying object replaces transaction 2 on the replica, while the staged 2
/// is replaced too (a staging backup put back), so the divergence is no proof
/// of another writer. The listing finds the replica's object unlike the
/// staged file: the staged files from 2 on must go and the next file is a
/// snapshot above 2. When that delete failed, the uploader had already taken
/// 2 as confirmed and uploaded the staged 3, built on the staged 2, onto the
/// other object (seed 0xd79).
fn a_divergence_at_two_before_its_failing_drop(deleted_first: u32) -> (Rig, Actor, i64) {
    let two = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(2).unwrap()));
    let other_two = |n: u8| {
        let (mut other, mut writer) = caught_up();
        other.commit(n);
        other.follow(&mut writer, T0 + 10, 20);
        block_on(other.remote.inner.read(&two, 0, ReadLen::CHUNK)).unwrap()
    };
    let (theirs, restored) = (other_two(9), other_two(7));
    let (mut rig, mut actor) = caught_up();
    rig.remote
        .inner
        .inject_failure_after_publish(transient(StoreOp::Upload));
    rig.commit(2);
    let mut now = T0 + 10;
    for _ in 0..20 {
        let tick = rig.tick(&mut actor, now);
        if let Some(Event::Retrying { until, .. }) = event(&tick) {
            now = until.unix_millis();
            break;
        }
    }
    for (store, bytes) in [
        (&rig.remote.inner, &theirs),
        (&rig.staging.inner, &restored),
    ] {
        block_on(async {
            let mut up = store
                .begin_upload(&two, ts(T0), WriteMode::Replace)
                .await
                .unwrap();
            up.write(bytes).await.unwrap();
            up.commit().await.unwrap();
        });
    }
    *rig.staging.deletes_before_failure.lock().unwrap() = Some(deleted_first);
    rig.commit(3);
    (rig, actor, now)
}

/// A drop that fails part-way, newest first, leaves the course naming the newest file, which
/// it deleted. The next sync step stages on from that position, over the hole; nothing reads
/// or sends the file that is gone, and the retried drop deletes everything from the diverged
/// id on, the file staged over the hole with it, and sets the course to a snapshot.
#[test]
fn a_failed_drop_leaves_the_course_naming_the_file_it_deleted() {
    let kind = |actor: &Actor| match actor.engine.course {
        Course::Unbooted => "unbooted",
        Course::Local(_) => "local",
        Course::Snapshot { .. } => "snapshot",
        Course::At { snapshot: None, .. } => "at",
        Course::At {
            snapshot: Some(_), ..
        } => "at, snapshot pending",
    };
    let (mut rig, mut actor, mut now) = a_divergence_at_two_before_its_failing_drop(1);
    let at = |actor: &Actor| (kind(actor), actor.position().map(|p| p.txid().get()));
    assert_eq!(staged(&rig), vec![1, 2]);
    let mut stand = |rig: &mut Rig, actor: &mut Actor| {
        let tick = rig.tick(actor, now);
        if let Some(Next::At(wake)) = next_of(&tick) {
            now = now.max(wake.unix_millis());
        }
        tick
    };
    let synced = stand(&mut rig, &mut actor);
    assert_eq!(event(&synced), Some(&Event::Synced { files: 1 }));
    assert_eq!(staged(&rig), vec![1, 2, 3]);
    let failed = stand(&mut rig, &mut actor);
    assert!(
        matches!(
            event(&failed),
            Some(Event::Retrying {
                fault: Fault::LocalIo,
                ..
            })
        ),
        "{failed:?}"
    );
    assert_eq!(staged(&rig), vec![1, 2], "the newest file, 3, is gone");
    assert_eq!(at(&actor), ("at", Some(3)), "and the course still names it");
    assert_eq!(actor.staged(), Txid::new(3));
    rig.commit(4);
    let synced = stand(&mut rig, &mut actor);
    assert_eq!(event(&synced), Some(&Event::Synced { files: 1 }));
    assert_eq!(
        staged(&rig),
        vec![1, 2, 4],
        "staged on from 3, over the hole"
    );
    assert_eq!(at(&actor), ("at", Some(4)));
    let mut dropped = None;
    for _ in 0..10 {
        let tick = stand(&mut rig, &mut actor);
        if matches!(event(&tick), Some(Event::Resnapshot(_))) {
            dropped = Some(tick);
            break;
        }
        let read_three = rig
            .staging
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|key| key.range().max().get() == 3);
        assert!(!read_three, "the deleted file was read: {tick:?}");
        let on_replica: Vec<u64> = Rig::files(&rig.remote, Level::ZERO)
            .iter()
            .map(|f| f.key.range().max().get())
            .collect();
        assert_eq!(on_replica, vec![1, 2], "nothing was sent: {tick:?}");
    }
    assert!(dropped.is_some(), "the drop never ran again");
    assert_eq!(staged(&rig), Vec::<u64>::new());
    assert_eq!(at(&actor), ("snapshot", None));
}

fn a_divergence_at_two_whose_drop_fails() -> (Rig, Vec<Tick>) {
    let (mut rig, mut actor, now) = a_divergence_at_two_before_its_failing_drop(0);
    let ticks = rig.follow(&mut actor, now, 60);
    (rig, ticks)
}

#[test]
fn a_failed_drop_after_a_divergence_uploads_nothing_built_on_it() {
    let (_rig, ticks) = a_divergence_at_two_whose_drop_fails();
    let put_three = ticks.iter().position(|tick| {
        matches!(event(tick), Some(Event::Uploaded(Did::Put(info))) if info.key.range().max() == Txid::new(3).unwrap())
    });
    let resnapshot = ticks
        .iter()
        .position(|tick| matches!(event(tick), Some(Event::Resnapshot(_))));
    let (Some(put_three), Some(resnapshot)) = (put_three, resnapshot) else {
        panic!("{ticks:?}");
    };
    assert!(resnapshot < put_three, "{ticks:?}");
}

/// The same divergence, with the listing that follows the failed drop: no snapshot of this
/// engine takes the id the divergence started from (the replica's object there may be compacted
/// into higher levels already), so no id holds two contents.
#[test]
fn a_failed_drop_after_a_divergence_takes_no_snapshot_at_the_diverged_id() {
    let (rig, ticks) = a_divergence_at_two_whose_drop_fails();
    let put_max = |tick: &Tick| match event(tick) {
        Some(Event::Uploaded(Did::Put(info))) => Some(info.key.range().max()),
        _ => None,
    };
    let two = Txid::new(2).unwrap();
    assert!(
        ticks.iter().filter_map(put_max).all(|put| put > two),
        "{ticks:?}"
    );
    assert!(
        ticks
            .iter()
            .any(|tick| matches!(event(tick), Some(Event::Resnapshot(_)))),
        "{ticks:?}"
    );
    let staged: Vec<Txid> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|info| info.key.range().max())
        .collect();
    assert!(
        !staged.contains(&two),
        "no snapshot took the diverged id: {staged:?}"
    );
}

/// BOOT-21 and BOOT-22 (D9 in `docs/BEHAVIOR.md`). A running engine whose ambiguous commit makes
/// it list the replica finds another writer's file above its own newest staged file and stops on
/// `OtherWriter`, the one stop the engine makes. A restart must not forget the stop:
/// a boot that took the other writer's file as history it is behind (`behind_remote`)
/// would snapshot after it and interleave two databases in one history. The boot refuses replica
/// files nothing vouches for (`crate::takeover`), so the restart stops again.
#[test]
fn a_restart_after_an_other_writer_stop_stops_again() {
    let (mut other, mut writer) = caught_up();
    other.commit(9);
    other.follow(&mut writer, T0 + 10, 20);
    other.commit(10);
    other.follow(&mut writer, T0 + 20, 20);
    let three = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(3).unwrap()));
    let theirs = block_on(other.remote.inner.read(&three, 0, ReadLen::CHUNK)).unwrap();
    let (mut rig, mut actor) = caught_up();
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&three, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(&theirs).await.unwrap();
        up.commit().await.unwrap();
    });
    rig.remote
        .inner
        .inject_failure_after_publish(transient(StoreOp::Upload));
    rig.commit(2);
    let ticks = rig.follow(&mut actor, T0 + 30, 60);
    assert_eq!(
        ticks.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "the running engine stops first: {ticks:?}"
    );
    let before = everything(&rig).1;
    let mut restarted = Actor::new(cfg());
    let ticks = rig.follow(&mut restarted, T0 + 40, 60);
    assert_eq!(
        ticks.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{ticks:?}"
    );
    assert_eq!(
        everything(&rig).1,
        before,
        "nothing is put over the other writer"
    );
}

#[test]
fn an_empty_replica_takes_any_page_size() {
    let mut rig = Rig::new();
    resize(&mut rig, big());
    let mut actor = Actor::new(cfg());
    let ticks = rig.settle(&mut actor, T0);
    assert!(
        ticks.iter().all(|tick| !matches!(tick, Tick::Stopped(_))),
        "{ticks:?}"
    );
    let (_, remote) = everything(&rig);
    assert!(!remote.is_empty());
}

#[test]
fn a_wal_that_returns_at_another_page_size_stops_before_staging() {
    let (mut rig, _) = caught_up();
    rig.wal.remove_file();
    let mut actor = Actor::new(cfg());
    rig.follow(&mut actor, T0 + 10, 50);
    let before = everything(&rig);
    resize(&mut rig, big());
    let ticks = rig.follow(&mut actor, T0 + 20, 50);
    assert!(ticks.last().is_some_and(page_size_changed), "{ticks:?}");
    assert_eq!(everything(&rig), before);
}

/// Each step back of the clock is reported once, by the reading that made it;
/// readings that only fail to move are not steps.
#[test]
fn clock_back_clamped_once() {
    let (mut rig, mut actor) = caught_up();
    let clamped = Event::Clamped(Clamped {
        prev: ts(T0),
        now: ts(T0 - 500),
    });
    assert_eq!(event(&rig.tick(&mut actor, T0 - 500)), Some(&clamped));
    let tick = rig.tick(&mut actor, T0 - 500);
    assert!(!matches!(event(&tick), Some(Event::Clamped(_))), "{tick:?}");
    let again = Event::Clamped(Clamped {
        prev: ts(T0),
        now: ts(T0 - 600),
    });
    assert_eq!(event(&rig.tick(&mut actor, T0 - 600)), Some(&again));
    rig.tick(&mut actor, T0 + 10);
    let again = rig.tick(&mut actor, T0 + 5);
    assert!(
        matches!(event(&again), Some(Event::Clamped(_))),
        "a new step back is reported"
    );
}

/// A clock stepped back by an hour does not freeze a one-second retry for
/// that hour: engine time keeps moving with the wall clock (at half speed
/// until the wall clock catches up), the wake it asks for is seconds of wall
/// clock away, and the upload goes through.
#[test]
fn a_backward_clock_step_does_not_freeze_a_retry_wait() {
    let (mut rig, mut actor) = caught_up();
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    rig.commit(2);
    let at = T0 + 1_000;
    assert_eq!(
        event(&rig.tick(&mut actor, at)),
        Some(&Event::Synced { files: 1 })
    );
    let failed = rig.tick(&mut actor, at);
    assert!(
        matches!(event(&failed), Some(Event::Retrying { until, .. }) if *until == ts(at + 1_000)),
        "{failed:?}"
    );
    let back = at - 3_600_000;
    assert!(matches!(
        event(&rig.tick(&mut actor, back)),
        Some(Event::Clamped(_))
    ));
    let waiting = rig.settle(&mut actor, back);
    assert_eq!(
        waiting.last().and_then(next_of),
        Some(Next::At(ts(back + 2_000))),
        "{waiting:?}"
    );
    let seen = rig.settle(&mut actor, back + 2_000);
    assert!(
        seen.iter()
            .any(|tick| matches!(event(tick), Some(Event::Uploaded(Did::Put(_))))),
        "{seen:?}"
    );
    assert_eq!(restored(&rig), 2);
}

/// After a step back the engine's time slews back onto the wall clock:
/// once the wall clock has run twice the step, the two agree again, and a
/// retry wait takes its own length of wall clock.
#[test]
fn engine_time_rejoins_the_wall_clock_after_a_step_back() {
    let (mut rig, mut actor) = caught_up();
    let back = T0 - 10_000;
    rig.tick(&mut actor, back);
    rig.settle(&mut actor, back + 20_000);
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    rig.commit(2);
    let at = back + 20_000;
    rig.tick(&mut actor, at);
    let failed = rig.tick(&mut actor, at);
    assert!(
        matches!(event(&failed), Some(Event::Retrying { until, .. }) if *until == ts(at + 1_000)),
        "{failed:?}"
    );
}

#[test]
fn drain_finishes_uploads() {
    let (mut rig, mut actor) = caught_up();
    rig.commit(2);
    actor.begin_shutdown(actor.shutdown_deadline(ts(T0 + 10)));
    let seen = rig.follow(&mut actor, T0 + 10, 20);
    assert!(
        matches!(seen.last(), Some(Tick::Drained { txid: Some(_) })),
        "{seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|t| matches!(event(t), Some(Event::Maintained { .. })))
    );
    let newest = Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .map(|f| f.key.range().max())
        .max();
    let staged = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|f| f.key.range().max())
        .max();
    assert_eq!(newest, staged);
}

#[test]
fn drain_deadline_stops() {
    let (mut rig, mut actor) = caught_up();
    for _ in 0..20 {
        rig.remote
            .inner
            .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    }
    rig.commit(2);
    actor.begin_shutdown(actor.shutdown_deadline(ts(T0 + 10)));
    let seen = rig.follow(&mut actor, T0 + 10, 50);
    // Transaction 2 is synced and staged, not uploaded: no WAL bytes left,
    // one staged file.
    assert_eq!(
        seen.last(),
        Some(&Tick::DeadlineReached(Unfinished {
            unsynced_wal_bytes: Some(0),
            staged_not_uploaded: Some(1),
        })),
        "{seen:?}"
    );
    assert_eq!(
        rig.tick(&mut actor, T0 + 60_000),
        Tick::Stopped(StopCause::Shutdown)
    );
}

/// A deadline that leaves more staged files than one listing page holds counts every one of
/// them, never only the first page's: the count is what an operator is told was left behind.
#[test]
fn a_deadline_counts_staged_files_past_the_first_page() {
    let (mut rig, mut actor) = caught_up();
    let past_one_page = u64::from(PageLimit::MAX_RAW) + 2;
    for n in 100..100 + past_one_page {
        let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(n).unwrap()));
        block_on(async {
            let mut up = rig
                .staging
                .inner
                .begin_upload(&key, ts(T0), WriteMode::Replace)
                .await
                .unwrap();
            up.write(b"x").await.unwrap();
            up.commit().await.unwrap();
        });
    }
    rig.commit(2);
    actor.begin_shutdown(ts(T0 + 10));
    let tick = rig.tick(&mut actor, T0 + 10);
    assert!(
        matches!(
            tick,
            Tick::DeadlineReached(Unfinished { staged_not_uploaded, .. })
                if staged_not_uploaded.map(u64::from) == Some(past_one_page)
        ),
        "{tick:?}"
    );
}

/// A zero deadline with a commit not yet synced ends at once, counting the
/// commit's WAL bytes, and retries nothing (Go's `TestDB_Close_SyncRetry`,
/// zero timeout).
#[test]
fn a_zero_deadline_reports_unsynced_bytes_and_does_no_work() {
    let (mut rig, mut actor) = caught_up();
    let before = rig.wal.committed_end().offset().get();
    rig.commit(2);
    let after = rig.wal.committed_end().offset().get();
    let calls = rig.remote.calls();
    actor.begin_shutdown(ts(T0 + 10));
    let tick = rig.tick(&mut actor, T0 + 10);
    assert_eq!(
        tick,
        Tick::DeadlineReached(Unfinished {
            unsynced_wal_bytes: Some(after - before),
            staged_not_uploaded: Some(0),
        })
    );
    assert_eq!(rig.remote.calls(), calls);
}

/// The same after the WAL restarted under the actor: every committed byte of
/// the new generation is unsynced, however far the old one was synced.
#[test]
fn a_zero_deadline_after_a_restart_counts_the_whole_new_generation() {
    let (mut rig, mut actor) = caught_up();
    for n in 2..=3 {
        commit_and_settle(&mut rig, &mut actor, n, T0 + 1);
    }
    rig.wal.force_restart();
    rig.commit(4);
    let committed = rig.wal.committed_end().offset().get();
    actor.begin_shutdown(ts(T0 + 10));
    let tick = rig.tick(&mut actor, T0 + 10);
    assert_eq!(
        tick,
        Tick::DeadlineReached(Unfinished {
            unsynced_wal_bytes: Some(committed),
            staged_not_uploaded: Some(0),
        })
    );
}

/// A staged file that is gone holds nothing. The deadline then counts every committed byte of the
/// WAL, though the engine staged them all and still has that position. When staging cannot be
/// listed, nothing says the file is there, and the count is the same.
#[test]
fn a_deadline_after_the_newest_staged_file_is_gone_counts_the_whole_wal() {
    for (unlisted, files) in [(false, 0), (true, 1)] {
        let (mut rig, mut actor) = caught_up();
        for _ in 0..20 {
            rig.remote
                .inner
                .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
        }
        rig.commit(2);
        rig.settle(&mut actor, T0 + 1);
        let newest = FileKey::staged(actor.staged().unwrap());
        assert_eq!(newest.range().max().get(), 2);
        let committed = rig.wal.committed_end().offset().get();
        block_on(rig.staging.inner.delete(&[newest])).unwrap();
        if unlisted {
            rig.staging
                .inner
                .inject_failure(StoreOp::List, transient(StoreOp::List));
        }
        actor.begin_shutdown(ts(T0 + 10));
        assert_eq!(
            rig.tick(&mut actor, T0 + 10),
            Tick::DeadlineReached(Unfinished {
                unsynced_wal_bytes: Some(committed),
                staged_not_uploaded: Some(files),
            }),
            "unlisted: {unlisted}"
        );
    }
}

/// A staging write that failed after its file landed (the commit's fsync failed) leaves a file
/// the engine has no record of. With staging unlistable too, the count cannot tell, so it counts
/// the file: high, never low.
#[test]
fn a_deadline_with_staging_unlistable_after_a_failed_stage_counts_the_file_it_may_have_left() {
    let (mut rig, mut actor) = caught_up();
    rig.staging
        .inner
        .inject_failure_after_publish(StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::ConnectionReset,
        });
    rig.commit(2);
    let failed = rig.tick(&mut actor, T0 + 1);
    assert!(
        matches!(event(&failed), Some(Event::Retrying { .. })),
        "{failed:?}"
    );
    assert_eq!(Rig::files(&rig.staging, Level::ZERO).len(), 2);
    rig.staging
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    actor.begin_shutdown(ts(T0 + 1));
    let tick = rig.tick(&mut actor, T0 + 1);
    assert!(
        matches!(
            tick,
            Tick::DeadlineReached(Unfinished { staged_not_uploaded: Some(files), .. }) if files >= 1
        ),
        "{tick:?}"
    );
}

/// A stage that failed after its file landed and was then written again whole leaves nothing the
/// engine has no record of: with staging unlistable, the count is the file, not one more or fewer.
#[test]
fn a_deadline_after_a_failed_stage_that_was_staged_again_counts_the_file_once() {
    let (mut rig, mut actor) = caught_up();
    rig.staging
        .inner
        .inject_failure_after_publish(StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::ConnectionReset,
        });
    for _ in 0..20 {
        rig.remote
            .inner
            .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    }
    rig.commit(2);
    let failed = rig.tick(&mut actor, T0 + 1);
    assert!(
        matches!(event(&failed), Some(Event::Retrying { .. })),
        "{failed:?}"
    );
    rig.settle(&mut actor, T0 + 60_000);
    assert_eq!(Rig::files(&rig.staging, Level::ZERO).len(), 1);
    rig.staging
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    actor.begin_shutdown(ts(T0 + 60_000));
    let tick = rig.tick(&mut actor, T0 + 60_000);
    assert!(
        matches!(
            tick,
            Tick::DeadlineReached(Unfinished {
                staged_not_uploaded: Some(1),
                ..
            })
        ),
        "{tick:?}"
    );
}

/// Before a boot the engine has no position to count from. A listing of staging that fails
/// leaves the number of files unknown, not 0.
#[test]
fn a_deadline_before_the_boot_with_staging_unlistable_reports_the_files_unknown() {
    let (mut rig, _) = caught_up();
    for (fails, files) in [(false, Some(1)), (true, None)] {
        let mut actor = Actor::new(cfg());
        if fails {
            rig.staging
                .inner
                .inject_failure(StoreOp::List, transient(StoreOp::List));
        }
        actor.begin_shutdown(ts(T0 + 10));
        let tick = rig.tick(&mut actor, T0 + 10);
        assert!(
            matches!(
                tick,
                Tick::DeadlineReached(Unfinished { staged_not_uploaded, .. })
                    if staged_not_uploaded == files
            ),
            "fails: {fails}: {tick:?}"
        );
    }
}

/// With the committed end unreadable the WAL file's length bounds the bytes from above; with the
/// length unreadable too they are unknown, not 0.
#[test]
fn a_deadline_with_the_wal_unreadable_reports_the_bytes_unknown() {
    for unstatted in [false, true] {
        let (mut rig, mut actor) = caught_up();
        rig.commit(2);
        let len = WalSource::len(&mut rig.wal).unwrap().unwrap().bytes();
        // One for the read at the start of the tick, one for the report's.
        rig.wal.inject(SourceOp::Committed, SourceError::Busy);
        rig.wal.inject(SourceOp::Committed, SourceError::Busy);
        if unstatted {
            rig.wal.inject(SourceOp::Len, SourceError::Busy);
        }
        actor.begin_shutdown(ts(T0 + 10));
        assert_eq!(
            rig.tick(&mut actor, T0 + 10),
            Tick::DeadlineReached(Unfinished {
                unsynced_wal_bytes: (!unstatted).then_some(len),
                staged_not_uploaded: Some(0),
            }),
            "unstatted: {unstatted}"
        );
    }
}

/// An older staged file does not stand for the newest one: with the newest gone, the deadline
/// counts every committed byte of the WAL, and with both there it counts none.
#[test]
fn an_older_staged_file_does_not_hold_the_newest_ones_bytes() {
    for gone in [false, true] {
        let (mut rig, mut actor) = caught_up();
        for _ in 0..40 {
            rig.remote
                .inner
                .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
        }
        for n in 2..=3 {
            rig.commit(n);
            rig.settle(&mut actor, T0 + i64::from(n));
        }
        let newest = FileKey::staged(actor.staged().unwrap());
        assert_eq!(newest.range().max().get(), 3);
        let committed = rig.wal.committed_end().offset().get();
        if gone {
            block_on(rig.staging.inner.delete(&[newest])).unwrap();
        }
        actor.begin_shutdown(ts(T0 + 10));
        assert_eq!(
            rig.tick(&mut actor, T0 + 10),
            Tick::DeadlineReached(Unfinished {
                unsynced_wal_bytes: Some(if gone { committed } else { 0 }),
                staged_not_uploaded: Some(if gone { 1 } else { 2 }),
            }),
            "gone: {gone}"
        );
    }
}

/// A second shutdown can shorten a drain and never lengthen it.
#[test]
fn a_second_shutdown_keeps_the_earlier_deadline() {
    let (_rig, mut actor) = caught_up();
    actor.begin_shutdown(ts(T0 + 1_000));
    actor.begin_shutdown(ts(T0 + 5_000));
    assert_eq!(
        actor.phase(),
        Phase::Draining {
            deadline: ts(T0 + 1_000)
        }
    );
    actor.begin_shutdown(ts(T0 + 10));
    assert_eq!(
        actor.phase(),
        Phase::Draining {
            deadline: ts(T0 + 10)
        }
    );
}

/// A backfill the actor did not run is counted; its own checkpoints are not.
#[test]
fn an_app_checkpoint_is_counted_and_its_own_is_not() {
    let (mut rig, mut actor) = caught_up();
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    assert_eq!(actor.app_checkpoints_ran(), 0);
    let frames = rig.wal.committed_end().frame_count();
    assert!(rig.wal.backfill(frames) > 0);
    rig.commit(3);
    rig.settle(&mut actor, T0 + 20);
    assert_eq!(actor.app_checkpoints_ran(), 1);
    // A restart nobody here asked for is a second one.
    rig.wal.force_restart();
    rig.commit(4);
    rig.settle(&mut actor, T0 + 30);
    assert_eq!(actor.app_checkpoints_ran(), 2);
}

#[test]
fn the_actor_s_own_checkpoint_is_not_an_app_checkpoint() {
    let mut rig = Rig::new();
    let cfg = ActorConfig {
        checkpoint: CheckpointConfig {
            interval: None,
            min_pages: NonZeroU32::new(1),
            truncate_pages: None,
        },
        ..cfg()
    };
    let mut actor = Actor::new(cfg);
    let mut seen = rig.settle(&mut actor, T0);
    for n in 2..6 {
        rig.commit(n);
        seen.extend(rig.settle(&mut actor, T0 + i64::from(n) * 1_000));
    }
    assert!(
        seen.iter()
            .any(|t| matches!(event(t), Some(Event::Checkpointed { .. }))),
        "{seen:?}"
    );
    assert_eq!(actor.app_checkpoints_ran(), 0, "{seen:?}");
}

/// A drain whose upload fails a few times retries inside the deadline and
/// ends drained, with every committed transaction on the replica.
#[test]
fn a_drain_retries_a_transient_upload_and_drains() {
    let (mut rig, mut actor) = caught_up();
    for _ in 0..3 {
        rig.remote
            .inner
            .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    }
    rig.commit(2);
    actor.begin_shutdown(actor.shutdown_deadline(ts(T0 + 10)));
    let seen = rig.follow(&mut actor, T0 + 10, 50);
    assert_eq!(
        seen.last(),
        Some(&Tick::Drained { txid: Txid::new(2) }),
        "{seen:?}"
    );
    let retries = seen
        .iter()
        .filter(|t| matches!(event(t), Some(Event::Retrying { .. })))
        .count();
    assert_eq!(retries, 3, "{seen:?}");
    let newest = Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .map(|f| f.key.range().max().get())
        .max();
    assert_eq!(newest, Some(2));
}

/// A drain against a store that throttles with a named wait waits it out
/// inside the deadline and ends drained.
#[test]
fn a_drain_waits_out_a_throttled_upload_and_drains() {
    let (mut rig, mut actor) = caught_up();
    for _ in 0..2 {
        rig.remote
            .inner
            .inject_failure(StoreOp::Upload, throttled(StoreOp::Upload, 2_000));
    }
    rig.commit(2);
    actor.begin_shutdown(actor.shutdown_deadline(ts(T0 + 10)));
    let seen = rig.follow(&mut actor, T0 + 10, 50);
    assert_eq!(
        seen.last(),
        Some(&Tick::Drained { txid: Txid::new(2) }),
        "{seen:?}"
    );
    let waits: Vec<Timestamp> = seen
        .iter()
        .filter_map(|t| match event(t) {
            Some(Event::Retrying { until, .. }) => Some(*until),
            Some(_) | None => None,
        })
        .collect();
    assert_eq!(waits, vec![ts(T0 + 2_010), ts(T0 + 4_010)], "{seen:?}");
    let newest = Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .map(|f| f.key.range().max().get())
        .max();
    assert_eq!(newest, Some(2));
}

/// The fault events a run produced: each is one call of `policy`.
fn routed(seen: &[Tick]) -> usize {
    seen.iter()
        .filter(|t| {
            matches!(t, Tick::Stopped(_))
                || matches!(
                    event(t),
                    Some(Event::Retrying { .. } | Event::Degraded { .. } | Event::Resnapshot(_))
                )
        })
        .count()
}

#[derive(Clone, Copy, Debug)]
enum Site {
    Remote(StoreOp),
    Staging(StoreOp),
    Wal(SourceOp),
}

fn store_errors(op: StoreOp) -> Vec<StoreError> {
    vec![
        transient(op),
        StoreError::Throttled {
            op,
            retry_after: None,
        },
        StoreError::Denied {
            op,
            why: crate::store::Denied::Credentials,
        },
        StoreError::Refused { op, status: 500 },
    ]
}

fn source_errors() -> Vec<SourceError> {
    vec![
        SourceError::Io(ErrorKind::Other),
        SourceError::Busy,
        SourceError::DiskFull,
        SourceError::FsyncFailed,
    ]
}

#[test]
fn policy_called_once_per_fault() {
    let sites = [
        Site::Remote(StoreOp::List),
        Site::Remote(StoreOp::Upload),
        Site::Staging(StoreOp::Read),
        Site::Staging(StoreOp::Upload),
        Site::Wal(SourceOp::Committed),
        Site::Wal(SourceOp::Open),
    ];
    for site in sites {
        let count = match site {
            Site::Remote(op) | Site::Staging(op) => store_errors(op).len(),
            Site::Wal(_) => source_errors().len(),
        };
        for which in 0..count {
            let mut rig = Rig::new();
            match site {
                Site::Remote(op) => rig
                    .remote
                    .inner
                    .inject_failure(op, store_errors(op).remove(which)),
                Site::Staging(op) => rig
                    .staging
                    .inner
                    .inject_failure(op, store_errors(op).remove(which)),
                Site::Wal(op) => rig.wal.inject(op, source_errors().remove(which)),
            }
            let mut actor = Actor::new(cfg());
            let seen = rig.follow(&mut actor, T0, 60);
            assert_eq!(routed(&seen), 1, "{site:?} #{which}: {seen:?}");
        }
    }
}

proptest::proptest! {
    #[test]
    fn idle_tick_does_no_io(
        history in proptest::collection::vec((0u8..3, 0i64..5_000), 0..8),
        idle in 1usize..6,
    ) {
        let mut rig = Rig::new();
        let mut config = cfg();
        config.checkpoint.min_pages = Some(nz(2));
        let mut actor = Actor::new(config);
        let mut now = T0;
        for (what, wait) in history {
            now = now.saturating_add(wait);
            match what {
                0 => rig.commit(7),
                1 => { rig.tick(&mut actor, now); }
                _ => { rig.settle(&mut actor, now); }
            }
        }
        now = now.saturating_add(1);
        rig.settle(&mut actor, now);
        let io = rig.io();
        for _ in 0..idle {
            let tick = rig.tick(&mut actor, now);
            proptest::prop_assert_eq!(event(&tick), Some(&Event::Idle));
        }
        proptest::prop_assert_eq!(rig.io(), io);
    }
}

/// The non-test Rust sources of the actor: every `.rs` file under `actor/` outside the test
/// files, so a module moved out of `actor.rs` is scanned without a list to update.
fn actor_sources(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if path.is_dir() {
            if name != "tests" {
                actor_sources(&path, out);
            }
        } else if name.ends_with(".rs") && name != "tests.rs" {
            out.push(path);
        }
    }
}

#[test]
fn job_match_is_exhaustive() {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = vec![src.join("actor.rs")];
    actor_sources(&src.join("actor"), &mut files);
    for known in [
        "actor.rs",
        "boot.rs",
        "checkpoint.rs",
        "clock.rs",
        "drain.rs",
        "drive.rs",
        "lag.rs",
        "local.rs",
        "once.rs",
        "once_retention.rs",
        "parts.rs",
        "short.rs",
        "state.rs",
    ] {
        assert!(
            files
                .iter()
                .any(|f| f.file_name().and_then(|n| n.to_str()) == Some(known)),
            "the walk missed {known}"
        );
    }
    for path in files {
        let source = std::fs::read_to_string(&path).unwrap();
        // An inline test module closes the file's non-test code.
        let non_test = source.split("#[cfg(test)]\nmod tests").next().unwrap_or("");
        for (line, text) in non_test.lines().enumerate() {
            assert!(
                !text.contains(concat!("_ ", "=>")),
                "{}:{}: a wildcard arm hides a variant",
                path.display(),
                line + 1
            );
        }
    }
}

#[test]
fn checkpoint_call_is_recorded() {
    // The checkpointer's log is how the tests above count checkpoints.
    let mut rig = Rig::new();
    let mut config = cfg();
    config.checkpoint.min_pages = Some(nz(1));
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    assert!(
        rig.ck
            .calls()
            .iter()
            .any(|c| matches!(c, CheckpointCall::Checkpoint(CheckpointMode::Passive)))
    );
}

/// The newest transaction in staging.
fn newest_staged(rig: &Rig) -> Option<Txid> {
    staged(rig).last().and_then(|n| Txid::new(*n))
}

/// The last transaction of every staged level-0 file, oldest first.
fn staged(rig: &Rig) -> Vec<u64> {
    Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|f| f.key.range().max().get())
        .collect()
}

fn level_one_max(rig: &Rig) -> Option<u64> {
    Rig::files(&rig.remote, Level::new(1)?)
        .last()
        .map(|f| f.key.range().max().get())
}

/// When maintenance next lists after an upload at `now` under [`cfg`].
fn listing_due(now: i64) -> i64 {
    listing_after_upload(ts(now), &cfg().maintenance).unix_millis()
}

/// Commits `n` and runs the actor until it has staged and uploaded it.
fn commit_and_settle(rig: &mut Rig, actor: &mut Actor, n: u8, now: i64) {
    rig.commit(n);
    rig.settle(actor, now);
}

#[test]
fn job_retry_reports_the_levels_wait() {
    let (mut rig, mut actor) = caught_up();
    let uploaded = T0 + 60_000;
    rig.commit(2);
    assert_eq!(
        event(&rig.tick(&mut actor, uploaded)),
        Some(&Event::Synced { files: 1 })
    );
    assert!(matches!(
        event(&rig.tick(&mut actor, uploaded)),
        Some(Event::Uploaded(_))
    ));
    let at = listing_due(uploaded);
    // The level-1 compaction's output write fails; the wait is the level's.
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    let failed = (0..5)
        .map(|_| rig.tick(&mut actor, at))
        .find(|t| matches!(event(t), Some(Event::Retrying { .. })))
        .unwrap();
    let until = ts(at + 10_000);
    assert!(
        matches!(event(&failed), Some(Event::Retrying { until: u, .. }) if *u == until),
        "{failed:?}"
    );
    let seen = rig.settle(&mut actor, at);
    let next = seen.last().and_then(next_of);
    assert!(
        matches!(next, Some(Next::At(t)) if t <= until),
        "the next wake is no later than the level's: {seen:?}"
    );
}

const TASKS: [Task; 5] = [
    Task::Sync,
    Task::Checkpoint,
    Task::Upload,
    Task::Prune,
    Task::Maintenance,
];

/// Every deadline the actor holds, read from where each is kept.
fn held(actor: &Actor) -> Vec<Timestamp> {
    let running = actor.phase() == Phase::Running;
    let mut held: Vec<Timestamp> = TASKS
        .iter()
        .filter(|task| running || matches!(task, Task::Sync | Task::Upload))
        .filter_map(|task| actor.kept.tasks.get(*task).until())
        .collect();
    if running {
        if let Next::At(at) = actor.engine.gate {
            held.push(at);
        }
        held.extend(actor.engine.maintain.until);
    }
    if let Phase::Draining { deadline } = actor.phase() {
        held.push(deadline);
    }
    held
}

proptest::proptest! {
    #[test]
    fn next_is_never_after_a_held_deadline(
        waits in proptest::collection::vec(proptest::option::of(-3_000i64..3_000), 5),
        gate in 0u8..3,
        gate_at in -3_000i64..3_000,
        maintain in proptest::option::of(-3_000i64..3_000),
        draining in proptest::bool::ANY,
    ) {
        let (mut rig, mut actor) = caught_up();
        let now = T0.saturating_add(10_000);
        let at = |offset: i64| ts(now.saturating_add(offset));
        for (task, wait) in TASKS.iter().zip(waits) {
            if let Some(wait) = wait {
                actor.kept.tasks.get_mut(*task).fail(|_| at(wait));
            }
        }
        actor.engine.gate = match gate {
            0 => Next::Now,
            1 => Next::At(at(gate_at)),
            _ => Next::OnWalChange,
        };
        actor.engine.maintain.until = maintain.map(at);
        if draining {
            actor.begin_shutdown(actor.shutdown_deadline(ts(now)));
        }
        let soonest = held(&actor).into_iter().min();
        match actor.next(ts(now)) {
            Next::Now => {}
            Next::At(t) => {
                proptest::prop_assert!(soonest.is_some_and(|s| t <= s && s > ts(now)), "{t:?} {soonest:?}");
            }
            Next::OnWalChange => proptest::prop_assert_eq!(soonest, None),
        }
        // A tick with a passed deadline runs that task or lets the deadline go.
        let tick = rig.tick(&mut actor, now);
        if let Tick::Ran { next, .. } = tick {
            let passed = held(&actor).into_iter().any(|t| t <= ts(now));
            proptest::prop_assert!(!passed || next == Next::Now, "{tick:?}");
        }
    }
}

#[test]
fn prune_keeps_exactly_the_uncompacted_and_the_newest_staged_file() {
    let (mut rig, mut actor) = caught_up();
    assert_eq!(
        level_one_max(&rig),
        None,
        "level 1 starts above the first snapshot"
    );
    for n in 2..=4 {
        commit_and_settle(&mut rig, &mut actor, n, T0 + 1);
    }
    // Confirmed through 4, level 1 through 1, newest staged file 4: only 1 goes.
    assert_eq!(staged(&rig), vec![2, 3, 4]);
    // A new level-1 window compacts 2..=4; the newest staged file stays although compacted.
    let later = T0 + 60_000;
    rig.settle(&mut actor, later);
    assert_eq!(level_one_max(&rig), Some(4));
    rig.settle(&mut actor, later);
    assert_eq!(staged(&rig), vec![4]);
}

#[test]
fn the_newest_staged_file_stays_even_when_compacted() {
    let (rig, _actor) = caught_up();
    assert_eq!(
        level_one_max(&rig),
        None,
        "level 1 starts above the first snapshot"
    );
    assert_eq!(staged(&rig), vec![1]);
}

#[test]
fn nothing_is_pruned_before_the_first_listing() {
    let (mut rig, mut actor) = caught_up();
    for n in 2..=4 {
        commit_and_settle(&mut rig, &mut actor, n, T0 + 1);
    }
    // The old actor compacts 2..=4 but its prune fails.
    rig.staging
        .inner
        .inject_failure(StoreOp::Delete, transient(StoreOp::Delete));
    rig.settle(&mut actor, T0 + 60_000);
    assert_eq!(level_one_max(&rig), Some(4));
    let before = staged(&rig);
    assert_eq!(before, vec![2, 3, 4]);
    // A restart: the new actor knows nothing of level 1 until it lists.
    let mut actor = Actor::new(cfg());
    let mut now = T0 + 60_002;
    loop {
        let tick = rig.tick(&mut actor, now);
        if matches!(event(&tick), Some(Event::Maintained { .. })) {
            break;
        }
        assert_eq!(staged(&rig), before, "pruned before listing: {tick:?}");
        now += 1;
    }
    rig.settle(&mut actor, now);
    assert_eq!(staged(&rig), vec![4]);
}

#[test]
fn a_crash_between_prunes_boots_clean() {
    let (mut rig, mut actor) = caught_up();
    for n in 2..=6 {
        commit_and_settle(&mut rig, &mut actor, n, T0 + 1);
    }
    let later = T0 + 60_000;
    // Compact 2..=6, then stop before the actor prunes: delete only the
    // oldest by hand, as a prune that died after its first call would.
    rig.staging
        .inner
        .inject_failure(StoreOp::Delete, transient(StoreOp::Delete));
    rig.settle(&mut actor, later);
    assert_eq!(level_one_max(&rig), Some(6));
    let oldest = Rig::files(&rig.staging, Level::ZERO)[0].key;
    block_on(rig.staging.inner.delete(&[oldest])).unwrap();
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, later + 1);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let seen = rig.settle(&mut actor, later + 1);
    assert!(
        seen.iter().all(|t| !matches!(t, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(staged(&rig), vec![6]);
}

#[test]
fn a_failed_prune_blocks_nothing_else() {
    let (mut rig, mut actor) = caught_up();
    rig.staging
        .inner
        .inject_failure(StoreOp::Delete, transient(StoreOp::Delete));
    rig.commit(2);
    let mut seen = rig.settle(&mut actor, T0 + 1);
    rig.commit(3);
    seen.extend(rig.settle(&mut actor, T0 + 2));
    assert!(
        seen.iter()
            .any(|t| matches!(event(t), Some(Event::Retrying { .. }))),
        "the prune failed: {seen:?}"
    );
    let remote: Vec<u64> = Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .map(|f| f.key.range().max().get())
        .collect();
    assert_eq!(remote.last(), Some(&3), "uploads ran while the prune waits");
    rig.settle(&mut actor, T0 + 2_000);
    assert_eq!(staged(&rig), vec![2, 3]);
}

/// Stages 2..=4 and follows the actor to the day's snapshot, whose
/// retention deletes then fail with `errors`, in order. Returns when the
/// first failure was and when its retry is due.
fn retention_failure(
    rig: &mut Rig,
    actor: &mut Actor,
    errors: [StoreError; 2],
) -> (i64, Timestamp) {
    for n in 2..=4 {
        rig.commit(n);
        rig.settle(actor, T0 + 1);
    }
    for err in errors {
        rig.remote.inner.inject_failure(StoreOp::Delete, err);
    }
    tick_until(
        rig,
        actor,
        T0 + 60_000,
        "a retention delete to fail",
        |tick| match event(tick) {
            Some(Event::Retrying { until, .. }) => Some(*until),
            Some(_) | None => None,
        },
    )
}

/// Ticks at the instants the actor asks for, from `now`, until `found` takes a tick; returns
/// that instant and what it took. Bounded: an engine that never gets there (a snapshot that
/// never ends keeps asking for the next tick at once) fails here, not at the test runner's
/// timeout.
fn tick_until<T>(
    rig: &mut Rig,
    actor: &mut Actor,
    mut now: i64,
    what: &str,
    found: impl Fn(&Tick) -> Option<T>,
) -> (i64, T) {
    const TICKS: usize = 200;
    for _ in 0..TICKS {
        let tick = rig.tick(actor, now);
        if let Some(got) = found(&tick) {
            return (now, got);
        }
        assert!(!matches!(tick, Tick::Stopped(_)), "{tick:?}");
        match next_of(&tick) {
            Some(Next::Now) => {}
            Some(Next::At(at)) => now = at.unix_millis(),
            next => panic!("no tick came for {what}: {tick:?} {next:?}"),
        }
    }
    panic!("{what} did not come within {TICKS} ticks");
}

/// Settles at `now` and returns the first retry's due instant.
fn next_retry(rig: &mut Rig, actor: &mut Actor, now: i64) -> Option<Timestamp> {
    rig.settle(actor, now)
        .iter()
        .find_map(|tick| match event(tick) {
            Some(Event::Retrying { until, .. }) => Some(*until),
            Some(_) | None => None,
        })
}

const fn throttled(op: StoreOp, millis: u64) -> StoreError {
    StoreError::Throttled {
        op,
        retry_after: Some(Duration::from_millis(millis)),
    }
}

#[test]
fn a_failing_retention_delete_waits_and_doubles() {
    let (mut rig, mut actor) = caught_up();
    let errors = [transient(StoreOp::Delete), transient(StoreOp::Delete)];
    let (failed_at, until) = retention_failure(&mut rig, &mut actor, errors);
    assert_eq!(until, ts(failed_at + 1_000));
    // Before its wait the actor neither relists nor retries.
    let io = rig.io();
    for at in [failed_at, failed_at + 999] {
        let tick = rig.tick(&mut actor, at);
        assert_eq!(event(&tick), Some(&Event::Idle), "{tick:?}");
        assert_eq!(next_of(&tick), Some(Next::At(until)));
    }
    assert_eq!(rig.io(), io, "relisted or retried before the wait");
    // At the wait it relists, fails again, and the wait doubles.
    let second = next_retry(&mut rig, &mut actor, until.unix_millis());
    assert_eq!(second, Some(ts(until.unix_millis() + 2_000)));
}

#[test]
fn a_throttled_retention_delete_waits_the_later_of_both() {
    let (mut rig, mut actor) = caught_up();
    // A hint longer than the 1 s backoff, then one shorter than the 2 s.
    let errors = [
        throttled(StoreOp::Delete, 30_000),
        throttled(StoreOp::Delete, 500),
    ];
    let (failed_at, until) = retention_failure(&mut rig, &mut actor, errors);
    assert_eq!(until, ts(failed_at + 30_000));
    let second = next_retry(&mut rig, &mut actor, until.unix_millis());
    assert_eq!(second, Some(ts(until.unix_millis() + 2_000)));
}

/// Retention switched on in a running actor deletes at once: the run with it
/// off reached the day's snapshot and deleted nothing, and the switch lists
/// the replica again on the next tick at the same instant.
#[test]
fn switching_retention_on_deletes_at_the_same_instant() {
    let mut config = cfg();
    config.maintenance = config.maintenance.with_retention(RetentionMode::Off);
    let mut rig = Rig::new();
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    for n in 2..=4 {
        commit_and_settle(&mut rig, &mut actor, n, T0 + 1);
    }
    let mut now = T0 + 60_000;
    for _ in 0..200 {
        match next_of(&rig.tick(&mut actor, now)) {
            Some(Next::Now) => {}
            Some(Next::At(at)) if at.unix_millis() < T0 + 86_400_000 => now = at.unix_millis(),
            Some(Next::At(_) | Next::OnWalChange) | None => break,
        }
    }
    assert_eq!(rig.remote.deleted(), [], "retention is off");
    actor.set_retention(RetentionMode::Enforce);
    assert_eq!(actor.retention(), RetentionMode::Enforce);
    rig.settle(&mut actor, now);
    assert!(!rig.remote.deleted().is_empty(), "nothing deleted at {now}");
}

impl Rig {
    /// A rig whose replica lists last-modified times, so every created-at time a
    /// decision needs is a request.
    fn lazy() -> Self {
        let mut rig = Self::new();
        rig.remote = Counting {
            inner: MemStore::with_listed_last_modified(),
            ..Counting::default()
        };
        rig
    }
}

/// Commits `n`, syncs and uploads it, and stops before the tick that would
/// list the replica for maintenance.
fn stage_and_upload(rig: &mut Rig, actor: &mut Actor, n: u8, now: i64) {
    rig.commit(n);
    assert_eq!(
        event(&rig.tick(actor, now)),
        Some(&Event::Synced { files: 1 })
    );
    assert!(matches!(
        event(&rig.tick(actor, now)),
        Some(Event::Uploaded(_))
    ));
    // The staged copy is pruned before maintenance lists.
    assert!(matches!(
        event(&rig.tick(actor, now)),
        Some(Event::Maintained {
            event: MaintainedEvent::Deleted(1),
            ..
        })
    ));
}

#[test]
fn created_at_failure_is_a_maintain_fault() {
    let mut rig = Rig::lazy();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    // A level-1 file, so the next level-1 decision reads its created-at time (an empty level
    // starts above the snapshot and needs none).
    rig.commit(2);
    rig.settle(&mut actor, T0 + 1);
    rig.settle(&mut actor, listing_due(T0 + 1));
    assert!(level_one_max(&rig).is_some());
    stage_and_upload(&mut rig, &mut actor, 3, T0 + 60_010);
    let before = Rig::files(&rig.remote, Level::ZERO);
    // A throttle hint longer than the 1 s backoff, then one shorter than the 2 s.
    for millis in [30_000, 500] {
        rig.remote
            .inner
            .inject_failure(StoreOp::Read, throttled(StoreOp::Read, millis));
    }
    let at = listing_due(T0 + 60_010);
    let tick = rig.tick(&mut actor, at);
    let until = ts(at + 30_000);
    assert!(
        matches!(event(&tick), Some(Event::Retrying { until: u, .. }) if *u == until),
        "{tick:?}"
    );
    assert_eq!(Rig::files(&rig.remote, Level::ZERO), before, "a job ran");
    // Before its wait the task neither relists nor reads a created-at time.
    let io = rig.io();
    let idle = rig.tick(&mut actor, at + 29_000);
    assert_eq!(event(&idle), Some(&Event::Idle), "{idle:?} at {at}");
    assert_eq!(rig.io(), io);
    // At the wait it lists again and the next failure doubles the wait.
    let second = rig.tick(&mut actor, until.unix_millis());
    assert!(
        matches!(event(&second), Some(Event::Retrying { until: u, .. }) if *u == ts(until.unix_millis() + 2_000)),
        "{second:?}"
    );
    // Faults spent, the same tick succeeds: the listing was still owed.
    let again = rig.tick(&mut actor, until.unix_millis() + 2_000);
    assert!(
        matches!(event(&again), Some(Event::Maintained { created_at_read, .. }) if *created_at_read > 0),
        "{again:?}"
    );
}

#[test]
fn the_maintenance_event_counts_the_created_at_it_read() {
    let run = |mut rig: Rig| {
        let mut actor = Actor::new(cfg());
        let mut ticks = rig.settle(&mut actor, T0);
        for n in 2..=4 {
            rig.commit(n);
            ticks.extend(rig.settle(&mut actor, T0 + i64::from(n) * 10));
        }
        let waits: Vec<u64> = ticks
            .iter()
            .filter_map(|tick| match event(tick) {
                Some(Event::Maintained {
                    created_at_read, ..
                }) => Some(*created_at_read),
                Some(_) | None => None,
            })
            .collect();
        (waits, rig.remote.inner.created_at_calls())
    };
    let (stored, stored_calls) = run(Rig::new());
    assert!(stored.iter().all(|read| *read == 0), "{stored:?}");
    assert_eq!(stored_calls, 0);
    let (lazy, lazy_calls) = run(Rig::lazy());
    assert!(lazy.iter().any(|read| *read > 0), "{lazy:?}");
    assert!(lazy_calls > 0);
}

/// The level-0 files of `store` as (first, last) transactions.
fn ranges(store: &Counting) -> Vec<(u64, u64)> {
    Rig::files(store, Level::ZERO)
        .iter()
        .map(|f| (f.key.range().min().get(), f.key.range().max().get()))
        .collect()
}

/// Rewrites staged `n` through `torn`, as a power loss leaves a file whose
/// commit never returned.
fn tear(rig: &Rig, n: u64, torn: fn(Vec<u8>) -> Vec<u8>) {
    let store = &rig.staging.inner;
    let info = Rig::files(&rig.staging, Level::ZERO)
        .into_iter()
        .find(|f| f.key.range().max().get() == n)
        .unwrap();
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let bytes = block_on(store.read(&info.key, 0, all)).unwrap();
    block_on(store.delete(&[info.key])).unwrap();
    let bad = torn(bytes);
    block_on(async {
        let mut up = store
            .begin_upload(&info.key, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(&bad).await.unwrap();
        up.commit().await.unwrap();
    });
}

fn truncated(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.truncate(bytes.len() / 2);
    bytes
}

fn flipped(mut bytes: Vec<u8>) -> Vec<u8> {
    let at = bytes.len() / 2;
    bytes[at] ^= 0xFF;
    bytes
}

/// Page 1 of the latest state the replica restores to.
fn restored(rig: &Rig) -> u8 {
    let sink = MemSink::new();
    block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        sink.clone(),
    ))
    .unwrap();
    sink.published().unwrap().page(1).unwrap()[0]
}

/// The last transaction of each snapshot at the replica's level 0: a file
/// holding every page of the database.
fn snapshots(rig: &Rig) -> Vec<u64> {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .filter(|f| {
            let bytes = block_on(rig.remote.inner.read(&f.key, 0, all)).unwrap();
            let mut decoder = ReadDecoder::new(&bytes[..]);
            while decoder.next_event().unwrap().is_some() {}
            let done = decoder.finish().unwrap();
            done.page_count() == u64::from(done.header().commit())
        })
        .map(|f| f.key.range().max().get())
        .collect()
}

fn no_stop(seen: &[Tick]) {
    assert!(
        seen.iter().all(|t| !matches!(t, Tick::Stopped(_))),
        "{seen:?}"
    );
}

/// Stages one transaction per commit in `commits` while the replica's next
/// upload fails, so none of them reaches it before the retry.
fn stage_held(rig: &mut Rig, actor: &mut Actor, commits: &[u8], now: i64) {
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    for &n in commits {
        rig.commit(n);
        rig.settle(actor, now);
    }
}

/// A torn staged file the replica lacks goes with every staged file after
/// it. The WAL still follows the newest file left, so it holds the frames of
/// the dropped ones: they are staged again from it, with no snapshot.
#[test]
fn a_torn_staged_file_the_replica_lacks_is_dropped_and_staged_again_from_the_wal() {
    for torn in [truncated, flipped] {
        let (mut rig, mut actor) = caught_up();
        stage_held(&mut rig, &mut actor, &[2, 3, 4], T0 + 1);
        assert_eq!(
            (staged(&rig), ranges(&rig.remote)),
            (vec![2, 3, 4], vec![(1, 1)])
        );
        tear(&rig, 3, torn);
        let mut actor = Actor::new(cfg());
        let again = first_bad_read(&mut rig, &mut actor, T0 + 2);
        assert_eq!(staged(&rig), vec![2, 3, 4]);
        let boot = rig.tick(&mut actor, again);
        assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
        assert_eq!(staged(&rig), vec![2]);
        let seen = rig.settle(&mut actor, again);
        no_stop(&seen);
        assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3)]);
        assert_eq!(snapshots(&rig), vec![1]);
        assert_eq!(restored(&rig), 4);
    }
}

/// The same drop when the WAL has since restarted: nothing live holds the
/// dropped frames, so the next file is a snapshot, named for the lost file.
#[test]
fn a_torn_staged_file_whose_frames_the_wal_lost_costs_a_snapshot() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3, 4], T0 + 1);
    tear(&rig, 3, truncated);
    rig.wal.force_restart();
    rig.commit(5);
    let mut actor = Actor::new(cfg());
    let again = first_bad_read(&mut rig, &mut actor, T0 + 2);
    let boot = rig.tick(&mut actor, again);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::NewestStagedFileUnreadable)
        })
    );
    let seen = rig.settle(&mut actor, again);
    no_stop(&seen);
    assert_eq!(restored(&rig), 5);
}

#[test]
fn a_torn_staged_file_the_replica_holds_is_dropped_and_the_snapshot_takes_the_next() {
    for torn in [truncated, flipped] {
        let (mut rig, mut actor) = caught_up();
        commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
        commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
        stage_held(&mut rig, &mut actor, &[4], T0 + 1);
        assert_eq!(
            (staged(&rig), ranges(&rig.remote)),
            (vec![2, 3, 4], vec![(1, 1), (2, 2), (3, 3)])
        );
        tear(&rig, 3, torn);
        let mut actor = Actor::new(cfg());
        let again = first_bad_read(&mut rig, &mut actor, T0 + 2);
        assert_eq!(staged(&rig), vec![2, 3, 4]);
        let boot = rig.tick(&mut actor, again);
        assert_eq!(
            event(&boot),
            Some(&Event::Booted {
                cause: Some(SnapshotCause::NewestStagedFileUnreadable)
            })
        );
        assert_eq!(staged(&rig), vec![2]);
        let seen = rig.settle(&mut actor, again);
        no_stop(&seen);
        assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3), (4, 4)]);
        assert_eq!(snapshots(&rig), vec![1, 4]);
        assert_eq!(restored(&rig), 4);
    }
}

#[test]
fn the_upload_task_drops_a_staged_file_that_turned_unreadable_and_snapshots() {
    for torn in [truncated, flipped] {
        let (mut rig, mut actor) = caught_up();
        rig.commit(2);
        assert!(matches!(
            event(&rig.tick(&mut actor, T0 + 1)),
            Some(Event::Synced { .. })
        ));
        tear(&rig, 2, torn);
        let again = first_bad_read(&mut rig, &mut actor, T0 + 1);
        let lost = rig.tick(&mut actor, again);
        assert_eq!(
            event(&lost),
            Some(&Event::Resnapshot(
                SnapshotCause::NewestStagedFileUnreadable
            ))
        );
        assert_eq!(staged(&rig), vec![1]);
        let seen = rig.settle(&mut actor, again);
        no_stop(&seen);
        assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2)]);
        assert_eq!(snapshots(&rig), vec![1, 2]);
        assert_eq!(restored(&rig), 2);
    }
}

#[test]
fn a_crash_between_the_drop_and_the_snapshot_boots_clean() {
    let (mut rig, mut actor) = caught_up();
    rig.commit(2);
    rig.tick(&mut actor, T0 + 1);
    tear(&rig, 2, truncated);
    let again = first_bad_read(&mut rig, &mut actor, T0 + 1);
    let lost = rig.tick(&mut actor, again);
    assert_eq!(
        event(&lost),
        Some(&Event::Resnapshot(
            SnapshotCause::NewestStagedFileUnreadable
        ))
    );
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, again + 1);
    // Nothing staged was lost this time: the WAL carries on from staged 1.
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let seen = rig.settle(&mut actor, again + 1);
    no_stop(&seen);
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2)]);
    assert_eq!(restored(&rig), 2);
}

mod blocked_truncate;
mod boot_reads_newest_once;
mod boot_truncated;
mod checkpoint_failed;
mod create_only;
mod degraded;
mod fence_after_retention;
mod first_start;
mod hidden_newest;
mod index_reset;
mod lag;
mod level_holes;
mod levels_above_top;
mod listing;
mod live;
mod local;
mod newest_replica_file;
mod no_wal_yet;
mod once;
mod once_retention;
mod one_off;
mod own_checkpoint;
mod rejected_snapshot;
mod requested_snapshot_after_restart;
mod retry_after_hang;
mod rewound;
mod second_writer;
mod sliced;
mod sliced_compaction;
mod sliced_snapshot;
mod staging_space;
mod stamp;
mod sync_forced;
mod tasks;
mod vouch;
mod wal_barrier;
mod wal_truncated_mid_step;
mod witness;
mod work;
mod writes_held;

/// Ticks at `now` onto a staged file that fails verification for the first
/// time: one failed read deletes nothing and the task retries. Returns when
/// the retry is due, the tick whose read can drop it.
fn first_bad_read(rig: &mut Rig, actor: &mut Actor, now: i64) -> i64 {
    let tick = rig.tick(actor, now);
    match event(&tick) {
        Some(Event::Retrying {
            fault: Fault::StagedLost,
            until,
            ..
        }) => until.unix_millis(),
        _ => panic!("{tick:?}"),
    }
}

/// Whether any tick dropped staged files as unreadable.
fn lost_staged(seen: &[Tick]) -> bool {
    let lost = SnapshotCause::NewestStagedFileUnreadable;
    seen.iter().any(|tick| match event(tick) {
        Some(Event::Resnapshot(cause) | Event::Booted { cause: Some(cause) }) => *cause == lost,
        Some(_) | None => false,
    })
}

fn l0(n: u64) -> FileKey {
    FileKey::new(Level::ZERO, TxidRange::single(Txid::new(n).unwrap()))
}

/// One read of a sound staged file returns a flipped byte during boot's
/// sweep. A read that fails verification is evidence about the read: boot
/// deletes nothing on it, and the file is uploaded as it is. With and
/// without a takeover record already covering staging: asking for one is
/// itself a second read, so only a held record shows a first read deleting.
#[test]
fn one_bad_read_of_a_staged_file_at_boot_drops_nothing() {
    for held in [false, true] {
        one_bad_read_at_boot(held);
    }
}

fn one_bad_read_at_boot(held: bool) {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3, 4], T0 + 1);
    rig.staging.flip_next_read(l0(3));
    let mut actor = Actor::new(cfg());
    if held {
        actor.remember_takeover(crate::TakeoverRecord::through(Txid::new(4).unwrap()));
    }
    let first = rig.tick(&mut actor, T0 + 2);
    // The bad read deletes nothing: when the WAL could stage the files again,
    // a deletion would not show as a snapshot, only as files gone.
    assert_eq!(staged(&rig), vec![2, 3, 4], "{first:?}");
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    no_stop(&seen);
    assert!(!lost_staged(&seen), "{seen:?}");
    assert_eq!(restored(&rig), 4);
}

/// One read of a sound staged file returns a flipped byte while the upload
/// task copies it: nothing is dropped, and a later tick uploads it. With and
/// without a takeover record already covering staging, as at boot.
#[test]
fn one_bad_read_of_a_staged_file_while_uploading_drops_nothing() {
    for held in [false, true] {
        one_bad_read_while_uploading(held);
    }
}

fn one_bad_read_while_uploading(held: bool) {
    let (mut rig, mut actor) = caught_up();
    if held {
        actor.remember_takeover(crate::TakeoverRecord::through(Txid::new(2).unwrap()));
    }
    rig.commit(2);
    assert!(matches!(
        event(&rig.tick(&mut actor, T0 + 1)),
        Some(Event::Synced { .. })
    ));
    rig.staging.flip_next_read(l0(2));
    let seen = rig.follow(&mut actor, T0 + 1, 50);
    no_stop(&seen);
    assert!(!lost_staged(&seen), "{seen:?}");
    assert!(ranges(&rig.remote).contains(&(2, 2)));
    assert!(!snapshots(&rig).contains(&2));
    assert_eq!(restored(&rig), 2);
}

/// A file past the engine's position that a maintenance listing shows is another writer's:
/// maintenance plans nothing from that listing and the engine stops.
#[test]
fn maintenance_stops_on_a_file_past_its_position() {
    let (mut rig, mut actor) = caught_up();
    rig.commit(2);
    let seen = rig.follow(&mut actor, T0 + 10, 40);
    no_stop(&seen);
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&l0(5), ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"another writer").await.unwrap();
        up.commit().await.unwrap();
    });
    rig.commit(3);
    let seen = rig.follow(&mut actor, T0 + 700_000, 40);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// A boot removes what killed uploads left, in staging and in the replica, before it reads
/// anything else; the stores' wrappers forward the call.
#[test]
fn a_boot_removes_the_scratch_killed_uploads_left() {
    let mut rig = Rig::new();
    rig.staging.inner.plant_scratch(2);
    rig.remote.inner.plant_scratch(3);
    assert_eq!(
        (rig.staging.inner.scratch(), rig.remote.inner.scratch()),
        (2, 3)
    );
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0);
    assert!(
        matches!(event(&boot), Some(Event::Booted { .. })),
        "{boot:?}"
    );
    assert_eq!(rig.staging.inner.scratch(), 0);
    assert_eq!(rig.remote.inner.scratch(), 0);
}

/// An engine's Env prints its sources and stores.
#[test]
fn an_env_prints_its_parts() {
    let mut rig = Rig::new();
    let clock = FakeClock::new(ts(T0));
    let env = Env {
        wal: &mut rig.wal,
        db: &mut rig.db,
        ck: &mut rig.ck,
        staging: &rig.staging,
        remote: &rig.remote,
        clock: &clock,
        notice: &mut |_| {},
    };
    let text = format!("{env:?}");
    assert!(text.starts_with("Env { wal: "), "{text}");
    for part in ["db: ", "ck: ", "staging: ", "remote: ", ".. }"] {
        assert!(text.contains(part), "{part} in {text}");
    }
}

/// An application that commits before every tick keeps the sync step busy on each one, and
/// a sync that staged files must not end the tick before the upload step runs: else uploads never
/// run, replication halts with no failure for health to report (simulator seed 0x593, under
/// a lagging listing's hold). Uploads now take a turn ahead of the sync after
/// [`state::FAIR_SHARE`] ticks in a row that passed them over.
#[test]
fn uploads_keep_up_with_an_app_that_commits_every_tick() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    let start = actor.replicated();
    let mut seen = Vec::new();
    for n in 0..u8::try_from(4 * state::FAIR_SHARE).unwrap() {
        rig.commit(n.wrapping_add(2));
        seen.push(rig.tick(&mut actor, T0 + i64::from(n) + 1));
    }
    let uploads = seen
        .iter()
        .filter(|t| matches!(event(t), Some(Event::Uploaded(_))))
        .count();
    assert!(uploads >= 3, "uploads starved behind syncs: {seen:?}");
    assert!(actor.replicated() > start, "{seen:?}");
    // The share is exact: the tick after `FAIR_SHARE` syncs in a row is the upload's.
    let first = seen
        .iter()
        .position(|t| matches!(event(t), Some(Event::Uploaded(_))));
    assert_eq!(
        first,
        Some(usize::try_from(state::FAIR_SHARE).unwrap()),
        "{seen:?}"
    );
}

/// A staged file that turns unreadable is dropped and a snapshot takes its place, but nothing
/// has reached the replica: the upload failures before it still count toward a stall, so a
/// replica that stays down is reported degraded on time: the drop is not the
/// upload task's success and does not restart its count (simulator seeds 0x446 and 0x593).
#[test]
fn a_resnapshot_keeps_the_failed_uploads_toward_a_stall() {
    let stalled = crate::fault::STALLED_AFTER.get();
    let (mut rig, mut actor) = caught_up();
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    rig.commit(2);
    let (mut now, mut failures) = (T0 + 1, 0);
    for _ in 0..40 {
        if failures == stalled - 3 {
            break;
        }
        if let Some(Event::Retrying { until, .. }) = event(&rig.tick(&mut actor, now)) {
            failures += 1;
            now = until.unix_millis();
        }
    }
    assert_eq!(failures, stalled - 3);
    tear(&rig, 2, truncated);
    let again = first_bad_read(&mut rig, &mut actor, now);
    let lost = rig.tick(&mut actor, again);
    assert_eq!(
        event(&lost),
        Some(&Event::Resnapshot(
            SnapshotCause::NewestStagedFileUnreadable
        ))
    );
    let (mut now, mut after) = (again, 0);
    for _ in 0..40 {
        if actor.degraded(Task::Upload).is_some() {
            break;
        }
        if let Some(Event::Retrying { until, .. }) = event(&rig.tick(&mut actor, now)) {
            after += 1;
            now = until.unix_millis();
        }
    }
    assert!(actor.degraded(Task::Upload).is_some(), "never degraded");
    assert!(
        after <= 2,
        "{after} more failures before the stall was reported"
    );
}

/// A commit after the synced position that a WAL restart then abandoned breaks the read lock
/// the position was pinned under. The snapshot that follows is named for the generation
/// change, so the violation itself must reach the operator another way: it is counted.
#[test]
fn an_abandoned_commit_after_a_restart_is_counted_as_a_read_lock_violation() {
    let (mut rig, mut actor) = caught_up();
    assert_eq!(actor.read_lock_violations(), 0);
    rig.commit(2);
    rig.wal.force_restart();
    let tick = rig.tick(&mut actor, T0 + 1);
    assert_eq!(
        event(&tick),
        Some(&Event::Resnapshot(SnapshotCause::GenerationChanged)),
        "{tick:?}"
    );
    assert_eq!(actor.read_lock_violations(), 1);
}
