//! The send's phases against the real send state: whatever order the budget, the upload's
//! parts, the guard and the commit's answer come in, three laws hold (the bugs of the commits
//! that restarted a create-only send, took the guard at the begin, and kept a refused commit
//! out of the ledger):
//! - no byte goes to a create-only upload once the guard has turned to replace, and an upload
//!   is begun as a replace only under a guard that says replace or after the read-back of a
//!   torn object forced one (so another writer's object under the key is never written over
//!   while the guard is create-only);
//! - the ledger is told the file's id once for each commit that may have published it, and
//!   never for a commit a second read of the staged file failed before it published anything.
//!
//! The fake store models a commit that fails before publishing (its own error, a second read
//! that gave nothing) and a commit that publishes and then loses its answer. It cannot model
//! a part that landed while its answer was lost, nor an object another writer puts after the
//! send began.

use super::*;
use crate::mem::reread::{Rereads, RereadsUpload};
use crate::store::{Flight, Reread, Rest};

/// What the replica saw of each upload, in the order they began.
#[derive(Default)]
struct Seen {
    /// The mode an upload was begun with and the bytes it was handed.
    uploads: Vec<(WriteMode, u64)>,
    /// Commits asked of the store.
    commits: u32,
    /// The next commit publishes and then fails with a lost answer.
    lose_answer: bool,
    /// The error of the newest commit, if it failed.
    failed_commit: Option<StoreError>,
}

/// The replica: a store with scripted parts, recording what it was asked.
#[derive(Clone, Default)]
struct Spy {
    inner: Rereads,
    seen: Arc<Mutex<Seen>>,
}

impl Spy {
    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct SpyUpload {
    inner: RereadsUpload,
    seen: Arc<Mutex<Seen>>,
    at: usize,
}

impl SpyUpload {
    fn handed(&self, chunk: &[u8]) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let len = u64::try_from(chunk.len()).unwrap();
        if let Some((_, handed)) = seen.uploads.get_mut(self.at) {
            *handed = handed.saturating_add(len);
        }
    }
}

impl Upload for SpyUpload {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.handed(chunk);
        self.inner.write(chunk).await
    }

    async fn write_from(&mut self, chunk: &[u8], again: &dyn Reread) -> Result<(), StoreError> {
        self.handed(chunk);
        self.inner.write_from(chunk, again).await
    }

    async fn flight(&mut self, rest: Rest) -> Result<Flight, StoreError> {
        self.inner.flight(rest).await
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        let seen = Arc::clone(&self.seen);
        let mut committed = self.inner.commit().await;
        let mut seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
        if std::mem::take(&mut seen.lose_answer) && committed.is_ok() {
            committed = Err(transient());
        }
        seen.commits = seen.commits.saturating_add(1);
        seen.failed_commit = committed.as_ref().err().cloned();
        committed
    }

    async fn abort(self) -> Result<(), StoreError> {
        self.inner.abort().await
    }
}

impl ObjectStore for Spy {
    type Upload = SpyUpload;

    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.inner.remove_scratch().await
    }

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        self.inner.list(level, after, limit).await
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.inner.read(key, offset, len).await
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        self.inner.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<SpyUpload, StoreError> {
        let inner = self
            .inner
            .begin_sized_upload(key, created_at, mode, len)
            .await?;
        let mut seen = self.seen();
        let at = seen.uploads.len();
        seen.uploads.push((mode, 0));
        Ok(SpyUpload {
            inner,
            seen: Arc::clone(&self.seen),
            at,
        })
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.inner.delete(keys).await
    }
}

/// The other writer's object under the key.
fn other_bytes() -> Vec<u8> {
    encode_pages(1, 0x5A)
}

/// What the replica holds under the key before the send.
#[derive(Clone, Copy, Debug)]
enum Held {
    Nothing,
    /// The same bytes: a put whose answer was lost.
    Same,
    /// The start of the file: a torn put.
    Torn,
    /// Another file under the same key.
    Other,
}

/// How the commit goes wrong, if it does.
#[derive(Clone, Copy, Debug)]
enum Commit {
    Pass,
    /// The store fails it for its own reason.
    StoreFails,
    /// A second read of the staged file, which the commit's store makes, is refused.
    SecondReadRefused,
    /// A second read of the staged file comes back changed.
    SecondReadChanged,
    /// The store publishes the object and the answer is lost.
    AnswerLost,
}

/// One answer to a question about the upload's parts.
#[derive(Clone, Copy, Debug)]
enum Part {
    Room,
    Full,
    Idle,
    Failed,
}

#[derive(Clone, Debug)]
struct Scenario {
    hold_open: bool,
    held: Held,
    commit: Commit,
    /// The second read that goes wrong, counted over every held-open read.
    nth_read: u32,
    /// The step the guard turns to replace before, if one.
    turns_at: Option<usize>,
    /// Each step's budget and the answers about parts it gets.
    steps: Vec<(u64, Vec<Part>)>,
}

fn scenario() -> impl Strategy<Value = Scenario> {
    let held = prop_oneof![
        Just(Held::Nothing),
        Just(Held::Nothing),
        Just(Held::Same),
        Just(Held::Torn),
        Just(Held::Other),
    ];
    let commit = prop_oneof![
        3 => Just(Commit::Pass),
        1 => Just(Commit::StoreFails),
        1 => Just(Commit::SecondReadRefused),
        1 => Just(Commit::SecondReadChanged),
        1 => Just(Commit::AnswerLost),
    ];
    let part = prop_oneof![
        3 => Just(Part::Room),
        3 => Just(Part::Full),
        3 => Just(Part::Idle),
        1 => Just(Part::Failed),
    ];
    let budget = prop_oneof![1_u64..120, 100_u64..1500, 4000_u64..9000];
    let step = (budget, prop::collection::vec(part, 0..4));
    (
        any::<bool>(),
        held,
        commit,
        1_u32..8,
        prop::option::of(0_usize..20),
        prop::collection::vec(step, 1..40),
    )
        .prop_map(
            |(hold_open, held, commit, nth_read, turns_at, steps)| Scenario {
                hold_open,
                held,
                commit,
                nth_read,
                turns_at,
                steps,
            },
        )
}

/// Runs the scenario's steps and checks both laws after each.
fn run(scenario: &Scenario) {
    let staging = Probe::default();
    let bytes = stage(&staging.inner, 1);
    staging.log().hold_open = scenario.hold_open;
    let witnesses = Witnesses::trust_all(&staging.inner);
    let spy = Spy::default();
    match scenario.held {
        Held::Nothing => {}
        Held::Same => drop(put_bytes(&spy.inner.inner, key(1), &bytes)),
        Held::Torn => drop(put_bytes(
            &spy.inner.inner,
            key(1),
            &bytes[..bytes.len() / 2],
        )),
        Held::Other => drop(put_bytes(&spy.inner.inner, key(1), &other_bytes())),
    }
    let nth = scenario.nth_read;
    match scenario.commit {
        Commit::Pass => {}
        Commit::StoreFails => spy.inner.asked().own = Some(transient()),
        Commit::SecondReadRefused => {
            staging.log().fail_held_read = Some((nth, super::reread::refused_read()));
        }
        Commit::SecondReadChanged => staging.log().flip_held_read = Some(nth),
        Commit::AnswerLost => spy.seen().lose_answer = true,
    }
    let other = encode_pages(1, 0x5A);
    crate::reach::TOLD.with_borrow_mut(Vec::clear);
    let seconds = [super::reread::refused_read(), crate::mem::reread::lost()];
    let stores = (&Staging(&staging), &Replica(&spy));
    let mut reach = ReplicaReach::at(UploadState::At(None));
    let mut in_flight = InFlight::default();
    let mut guard = WriteMode::New;
    // What each create-only upload had been handed when the guard turned.
    let mut frozen: Vec<u64> = Vec::new();
    let mut told = 0_usize;
    let mut begun = 0_usize;
    for (n, (budget, parts)) in scenario.steps.iter().enumerate() {
        if scenario.turns_at == Some(n) && guard == WriteMode::New {
            guard = WriteMode::Replace;
            frozen = spy
                .seen()
                .uploads
                .iter()
                .map(|(_, handed)| *handed)
                .collect();
        }
        {
            let mut script = spy.inner.asked();
            script.flights.clear();
            script.flights.extend(parts.iter().map(|part| match part {
                Part::Room => Ok(Flight::Room),
                Part::Full => Ok(Flight::Full),
                Part::Idle => Ok(Flight::Idle),
                Part::Failed => Err(transient()),
            }));
        }
        let commits = spy.seen().commits;
        let before = commits;
        let mut left = *budget;
        let with = (&witnesses, guard, OtherWriter::Stop);
        let stepped = block_on(upload_step(
            &mut reach,
            stores,
            Some(txid(1)),
            with,
            (&mut in_flight, &mut left),
        ));
        let seen = spy.seen();
        // A commit that failed on a second read of the staged file published nothing; any
        // other that reached the store may have.
        let reached = seen.commits > commits
            && !seen
                .failed_commit
                .as_ref()
                .is_some_and(|err| seconds.contains(err));
        told = told.saturating_add(usize::from(reached));
        assert_eq!(
            reach.own_reach(),
            (told > 0).then(|| txid(1)),
            "step {n}: the ledger knows the id exactly when a commit may have published it"
        );
        crate::reach::TOLD.with(|log| {
            assert_eq!(
                *log.borrow(),
                vec![txid(1); told],
                "step {n}: the ledger is told once for each commit that may have published"
            );
        });
        for (at, (mode, _)) in seen.uploads.iter().enumerate().skip(begun) {
            let forced = matches!(scenario.held, Held::Torn) && before >= 1;
            match mode {
                WriteMode::Replace => assert!(
                    guard == WriteMode::Replace || forced,
                    "step {n}: upload {at} was begun as a replace under a create-only guard"
                ),
                WriteMode::New => assert_eq!(
                    guard,
                    WriteMode::New,
                    "step {n}: upload {at} was begun create-only under a replace guard"
                ),
            }
        }
        begun = seen.uploads.len();
        if guard == WriteMode::New && matches!(scenario.held, Held::Other) {
            assert_eq!(
                read_all(&spy.inner.inner, &key(1)),
                other,
                "step {n}: another writer's object was written over under a create-only guard"
            );
        }
        if guard == WriteMode::Replace {
            for (at, (mode, handed)) in seen.uploads.iter().enumerate() {
                if *mode == WriteMode::New {
                    assert_eq!(
                        Some(handed),
                        frozen.get(at),
                        "step {n}: a create-only upload was handed bytes after the guard turned"
                    );
                }
            }
        }
        drop(seen);
        match stepped {
            Ok(None) => {}
            Ok(Some(uploaded)) => {
                reach.answered(uploaded.state);
                if matches!(uploaded.did, Did::Put(_) | Did::AlreadyPut(_)) {
                    break;
                }
            }
            Err(failed) => reach.answered(failed.state),
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// The laws hold for every order of budgets, parts, guard turns and commit answers.
    #[test]
    fn the_guard_and_the_ledger_follow_every_phase_of_a_send(scenario in scenario()) {
        run(&scenario);
    }
}
