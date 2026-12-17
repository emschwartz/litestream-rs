//! The S3 path of the commands, in process: `FakeS3` behind the real
//! `S3Store` and the retry layer, holding the same files as a fixture's
//! directory replica.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use lsr_compat::{Manifest, Staged, all_fixtures, stage};
use lsr_core::conformance::block_on;
use lsr_core::{Depth, FakeClock, FileInfo, Inventory, RestoreTarget, verify};
use lsr_ltx::Timestamp;
use lsr_store_fs::FsStore;
use lsr_store_s3::{
    FakeS3, Fault, FaultTransport, S3Config, S3Credentials, S3Store, SecretString, Shape,
    Transport, object_key,
};

use super::*;
use crate::replica::remote;

const NOW: i64 = 1_700_000_000_000;

fn config() -> S3Config {
    let url = "s3://lsr-test/p?endpoint=http%3A%2F%2F127.0.0.1%3A9000&forcePathStyle=true";
    lsr_config::s3_config(
        Some(lsr_config::S3Url::parse(url).unwrap()),
        &lsr_config::S3Overrides::default(),
        &lsr_config::ProcessEnv,
    )
    .unwrap()
}

fn creds() -> S3Credentials {
    S3Credentials::new(
        "CANARYKEYID".to_owned(),
        SecretString::new("CANARY-SECRET".to_owned()),
    )
}

fn clock() -> FakeClock {
    FakeClock::new(Timestamp::from_unix_millis(NOW))
}

fn staged_fixtures() -> Vec<Staged> {
    let list = all_fixtures().unwrap();
    assert!(!list.is_empty());
    list.iter()
        .map(|fixture| stage(fixture, &Manifest::load(fixture).unwrap()).unwrap())
        .collect()
}

/// The fixture's files in a bucket, each with its stored created-at time unless `with_created_at`
/// is false. The bucket dates each object at the time its file was written, as a store whose
/// clock agrees with the writer's does.
fn bucket_of(staged: &Staged, with_created_at: bool) -> (FakeS3, Vec<FileInfo>) {
    let dir = FsStore::new(staged.replica());
    let infos = block_on(Inventory::load(&dir)).unwrap().files().to_vec();
    let config = config();
    let fake = FakeS3::new(&config, clock());
    for info in &infos {
        let path = staged
            .replica()
            .join("ltx")
            .join(info.key.level().to_string())
            .join(info.key.file_name());
        let written = info.created_at().unwrap().at();
        let created_at = written.to_string();
        let meta: &[(&str, &str)] = if with_created_at {
            &[("x-amz-meta-litestream-timestamp", created_at.as_str())]
        } else {
            &[]
        };
        let name = object_key(config.prefix(), &info.key);
        fake.put_raw(&name, fs::read(path).unwrap(), meta);
        fake.set_last_modified(&name, written);
    }
    (fake, infos)
}

/// The files by key, size and time: the origin of a created-at time differs by store.
fn by_time(files: &[FileInfo]) -> Vec<(lsr_core::FileKey, u64, Option<Timestamp>)> {
    files
        .iter()
        .map(|f| (f.key, f.size, f.created_at().map(|s| s.at())))
        .collect()
}

/// The fault layer shared between the store and the test that counts its requests.
struct Shared(Arc<FaultTransport<FakeS3>>);

impl Transport for Shared {
    fn send(
        &self,
        request: lsr_store_s3::HttpRequest,
    ) -> lsr_core::BoxFuture<'_, Result<lsr_store_s3::HttpResponse, lsr_store_s3::TransportError>>
    {
        self.0.send(request)
    }
}

fn s3_store<T: Transport>(transport: T) -> Remote<T> {
    remote(S3Store::with_transport(config(), creds(), transport, clock()).unwrap())
}

#[test]
fn files_over_s3_list_what_the_directory_lists() {
    for staged in staged_fixtures() {
        let (fake, infos) = bucket_of(&staged, true);
        let Done::Files {
            inventory,
            created_at_fallbacks,
            ..
        } = block_on(files_on_s3(&s3_store(fake), false, true)).unwrap()
        else {
            panic!("not files");
        };
        assert_eq!(by_time(inventory.files()), by_time(&infos));
        assert_eq!(created_at_fallbacks, Some(0));
    }
}

#[test]
fn files_over_s3_count_every_created_at_taken_from_last_modified() {
    let staged = staged_fixtures().remove(0);
    let (fake, infos) = bucket_of(&staged, false);
    let Done::Files {
        created_at_fallbacks,
        ..
    } = block_on(files_on_s3(&s3_store(fake), false, true)).unwrap()
    else {
        panic!("not files");
    };
    assert_eq!(
        created_at_fallbacks,
        Some(u64::try_from(infos.len()).unwrap())
    );
}

#[test]
fn files_prints_listed_created_at_without_heads() {
    let staged = staged_fixtures().remove(0);
    let (fake, infos) = bucket_of(&staged, true);
    let wire = Arc::new(FaultTransport::new(fake));
    let done = block_on(files_on_s3(
        &s3_store(Shared(Arc::clone(&wire))),
        false,
        false,
    ))
    .unwrap();
    let heads = wire
        .requests()
        .iter()
        .filter(|r| r.shape == Some(Shape::Head))
        .count();
    assert_eq!(heads, 0);
    let Done::Files {
        created_at_fallbacks,
        ..
    } = &done
    else {
        panic!("not files");
    };
    assert_eq!(*created_at_fallbacks, None);
    let text = crate::render::done(&done);
    assert_eq!(text.matches("(listed)").count(), infos.len(), "{text}");
    assert!(!text.contains("LastModified"), "{text}");
}

#[test]
fn files_with_created_at_sends_one_head_per_file() {
    let staged = staged_fixtures().remove(0);
    let (fake, infos) = bucket_of(&staged, true);
    let wire = Arc::new(FaultTransport::new(fake));
    block_on(files_on_s3(
        &s3_store(Shared(Arc::clone(&wire))),
        false,
        true,
    ))
    .unwrap();
    let heads = wire
        .requests()
        .iter()
        .filter(|r| r.shape == Some(Shape::Head))
        .count();
    assert_eq!(heads, infos.len());
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Database(Vec<u8>),
    Refused(String),
}

fn outcome(output: &Path, done: Result<Finished, CliError>) -> Outcome {
    match done {
        Ok(Finished::Restored { .. }) => Outcome::Database(fs::read(output).unwrap()),
        Ok(other) => panic!("not a restore: {other:?}"),
        Err(err) => Outcome::Refused(err.to_string()),
    }
}

fn how(target: RestoreTarget) -> How {
    How {
        meta: None,
        target,
        as_of_inside: AsOfInside::Refuse,
        clear_journal_files_first: false,
        integrity_check: IntegrityCheck::Off,
        if_replica_exists: false,
        existing: lsr_replica::local::Existing::Empty,
        txid_and_timestamp: false,
        url_timestamp: false,
    }
}

/// The latest state, with the full SQLite check: the fixtures are real databases.
fn latest_checked() -> How {
    How {
        integrity_check: IntegrityCheck::Full,
        ..how(RestoreTarget::Latest)
    }
}

#[test]
fn restore_and_verify_over_s3_equal_the_directory() {
    for staged in staged_fixtures() {
        let (fake, _) = bucket_of(&staged, true);
        let store = s3_store(fake);
        let dir = FsStore::new(staged.replica());
        let (dir_db, s3_db) = (staged.output("dir.db"), staged.output("s3.db"));
        let from_dir = outcome(
            &dir_db,
            block_on(restore_on(&dir, &dir_db, latest_checked())),
        );
        let from_s3 = outcome(
            &s3_db,
            block_on(restore_on(&store, &s3_db, latest_checked())),
        );
        assert_eq!(from_s3, from_dir);
        let want = block_on(verify(&dir, Depth::Contents)).unwrap();
        let got = block_on(verify(&store, Depth::Contents)).unwrap();
        assert_eq!(got.worst(), want.worst());
    }
}

/// A bucket used whole on a server that drops a leading slash, as MinIO: a replica under `0000/`
/// restores as the directory does.
#[test]
fn a_replica_under_0000_on_a_server_that_drops_the_slash_restores() {
    let staged = staged_fixtures().remove(0);
    let (fake, infos) = bucket_of(&staged, true);
    for info in &infos {
        let old = object_key(config().prefix(), &info.key);
        let new = old.strip_prefix("p/").unwrap();
        let (body, meta) = (fake.body_of(&old).unwrap(), fake.meta_of(&old).unwrap());
        let meta: Vec<_> = meta.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect();
        fake.put_raw(new, body, &meta);
        fake.delete_raw(&old);
    }
    fake.name_like_minio();
    let url = "s3://lsr-test/?endpoint=http%3A%2F%2F127.0.0.1%3A9000&forcePathStyle=true";
    let bare = lsr_config::s3_config(
        Some(lsr_config::S3Url::parse(url).unwrap()),
        &lsr_config::S3Overrides::default(),
        &lsr_config::ProcessEnv,
    )
    .unwrap();
    let store = remote(S3Store::with_transport(bare, creds(), fake, clock()).unwrap());
    let dir = FsStore::new(staged.replica());
    let (dir_db, s3_db) = (staged.output("dir.db"), staged.output("s3.db"));
    assert_eq!(
        outcome(
            &s3_db,
            block_on(restore_on(&store, &s3_db, latest_checked()))
        ),
        outcome(
            &dir_db,
            block_on(restore_on(&dir, &dir_db, latest_checked()))
        ),
    );
}

#[test]
fn a_403_is_an_environment_error_that_names_no_secret() {
    let staged = staged_fixtures().remove(0);
    let (fake, _) = bucket_of(&staged, true);
    let faults = FaultTransport::new(fake);
    faults.push(Fault::Status {
        on: Shape::List,
        status: 403,
        code: Some("AccessDenied"),
        retry_after: None,
    });
    let err = block_on(files_on_s3(&s3_store(faults), false, false)).unwrap_err();
    assert!(matches!(&err, CliError::Inventory(_)), "{err:?}");
    assert_eq!(exit_for_error(&err), Exit::Environment);
    let line = crate::render::error_line(&err);
    assert!(
        !line.contains("CANARY") && !line.contains("127.0.0.1"),
        "{line}"
    );
}

/// A restore against an endpoint whose listings keep failing stops retrying when the budget is
/// spent and says which endpoint, how many requests and what the last one failed with. A zero
/// budget is spent at the first failure, so the test needs no waiting.
#[test]
fn a_restore_that_cannot_list_names_the_endpoint_and_what_was_tried() {
    let staged = staged_fixtures().remove(0);
    let (fake, _) = bucket_of(&staged, true);
    let faults = FaultTransport::new(fake);
    for _ in 0..20 {
        faults.push(Fault::Status {
            on: Shape::List,
            status: 503,
            code: Some("SlowDown"),
            retry_after: None,
        });
    }
    let wire = Arc::new(faults);
    let store = crate::replica::restore_remote(
        S3Store::with_transport(config(), creds(), Shared(Arc::clone(&wire)), clock()).unwrap(),
        Duration::ZERO,
    )
    .unwrap();
    let output = staged.output("out.db");
    let done = block_on(restore_on(&store, &output, how(RestoreTarget::Latest)));
    let replica = Replica::S3(Box::new(config()));
    let err = name_listing_timeout(done.map(|_| ()), &store, &replica).unwrap_err();
    let CliError::ListingTimedOut {
        endpoint,
        budget,
        listings,
        last,
    } = &err
    else {
        panic!("not a listing timeout: {err:?}");
    };
    assert_eq!(endpoint, "http://127.0.0.1:9000/");
    // One request per level in the first batch, none retried.
    assert_eq!((*budget, *listings), (Duration::ZERO, 8));
    assert!(matches!(last, StoreError::Throttled { .. }), "{last:?}");
    assert_eq!(exit_for_error(&err), Exit::Environment);
    let line = crate::render::error_line(&err);
    assert!(
        line.contains("http://127.0.0.1:9000/") && line.contains("8 listing requests"),
        "{line}"
    );
    assert!(!line.contains("CANARY"), "{line}");
    assert_eq!(wire.requests().len(), 8);
}

/// An error that is not a spent budget is passed through as it came.
#[test]
fn a_restore_error_with_the_budget_unspent_is_not_renamed() {
    let staged = staged_fixtures().remove(0);
    let (fake, _) = bucket_of(&staged, true);
    let faults = FaultTransport::new(fake);
    faults.push(Fault::Status {
        on: Shape::List,
        status: 403,
        code: Some("AccessDenied"),
        retry_after: None,
    });
    let store = crate::replica::restore_remote(
        S3Store::with_transport(config(), creds(), faults, clock()).unwrap(),
        crate::replica::RESTORE_LISTING_BUDGET,
    )
    .unwrap();
    let output = staged.output("out.db");
    let done = block_on(restore_on(&store, &output, how(RestoreTarget::Latest)));
    let replica = Replica::S3(Box::new(config()));
    let err = name_listing_timeout(done.map(|_| ()), &store, &replica).unwrap_err();
    assert!(!matches!(err, CliError::ListingTimedOut { .. }), "{err:?}");
}

/// The stated deadline: a person waiting on a recovery hears within minutes, where the retry
/// policy alone took about half an hour (five tries of the 60 s request deadline per level).
#[test]
fn the_restore_listing_budget_is_two_minutes() {
    assert_eq!(
        crate::replica::RESTORE_LISTING_BUDGET,
        Duration::from_secs(120)
    );
}

/// The store the restore command opens is held to that budget, and the one other commands open
/// to none. The store prints the budget it was built with, so nothing has to time out.
#[test]
fn the_store_a_restore_opens_holds_the_listing_budget() {
    let keys = || Some(creds());
    let restore = crate::replica::open_s3_for_restore(config(), keys()).unwrap();
    let shown = format!("{restore:?}");
    assert!(
        shown.contains("listing: Some(ListingBudget { budget: 120s, .. })"),
        "{shown}"
    );
    assert!(!shown.contains("CANARY-SECRET"), "{shown}");
    let other = crate::replica::open_s3_with(config(), keys()).unwrap();
    assert!(format!("{other:?}").contains("listing: None"));
}

#[test]
fn a_throttled_listing_is_retried() {
    let staged = staged_fixtures().remove(0);
    let (fake, infos) = bucket_of(&staged, true);
    let faults = FaultTransport::new(fake);
    faults.push(Fault::Status {
        on: Shape::List,
        status: 503,
        code: Some("SlowDown"),
        retry_after: None,
    });
    let Done::Files { inventory, .. } =
        block_on(files_on_s3(&s3_store(faults), false, true)).unwrap()
    else {
        panic!("not files");
    };
    assert_eq!(by_time(inventory.files()), by_time(&infos));
}

/// A dry run reads the exact created-at times an as-of plan needs, as the restore does, and names
/// the chain the restore applies, or refuses as it does, over a bucket with stored created-at
/// times and over one without; it writes nothing.
#[test]
fn dry_run_over_s3_plans_what_the_restore_applies() {
    let mut read_total = 0_u64;
    for fixture in all_fixtures().unwrap() {
        let manifest = Manifest::load(&fixture).unwrap();
        let staged = stage(&fixture, &manifest).unwrap();
        let targets = manifest
            .targets
            .iter()
            .filter_map(|entry| entry.target.restore_target());
        for (target, stored) in targets.flat_map(|target| [(target, true), (target, false)]) {
            let (fake, _) = bucket_of(&staged, stored);
            let store = s3_store(fake);
            let output = staged.output("out.db");
            let planned = block_on(plan_on(&store, &output, how(target)));
            assert!(!output.exists());
            let restored = block_on(restore_on(&store, &output, how(target)));
            match (planned, restored) {
                (
                    Ok(Finished::Planned {
                        chain,
                        created_at_read,
                        ..
                    }),
                    Ok(Finished::Restored { restored, .. }),
                ) => {
                    assert_eq!(chain.reaches(), restored.reached(), "{target:?}");
                    assert_eq!(chain.files().len(), restored.files(), "{target:?}");
                    assert_eq!(created_at_read, restored.created_at_read(), "{target:?}");
                    read_total += created_at_read;
                }
                (Err(plan), Err(done)) => assert_eq!(plan.to_string(), done.to_string()),
                (plan, done) => panic!("{target:?}: dry run {plan:?}, restore {done:?}"),
            }
            if output.exists() {
                fs::remove_file(&output).unwrap();
            }
        }
    }
    assert!(read_total > 0, "an as-of target read created-at times");
}

/// A publish that failed says whether the database is at the output: before the link it
/// is not there; after it, it is there (complete and verified) but may not be durable.
#[test]
fn a_publish_failure_says_whether_the_database_is_visible() {
    let output = Path::new("/restore/app.db");
    for (error, visible) in [
        (
            lsr_replica::local::PublishError::NotVisible {
                target: output.to_owned(),
                step: lsr_replica::local::PublishStep::Link,
                source: std::io::Error::other("disk full"),
            },
            false,
        ),
        (
            lsr_replica::local::PublishError::VisibleNotDurable {
                target: output.to_owned(),
                step: lsr_replica::local::PublishStep::SyncName,
                source: std::io::Error::other("fsync failed"),
            },
            true,
        ),
    ] {
        let failed = RestoreError::Publish {
            left: lsr_core::PublishFailure::left(&error),
            source: Box::new(error),
        };
        let cli = CliError::from(failed);
        assert!(matches!(cli, CliError::Publish(_)), "{cli:?}");
        assert_eq!(exit_for_error(&cli), Exit::Environment);
        let line = crate::render::error_line(&cli);
        assert!(line.contains("/restore/app.db"), "{line}");
        let says_visible = line.contains("is published but may not survive a crash");
        let says_absent = line.contains("was not published");
        assert_eq!((says_visible, says_absent), (visible, !visible), "{line}");
    }
}

/// A store whose next listing of a level leaves out an object that reads still find.
struct Unlisting<S> {
    inner: S,
    /// Left out of the next listing of their level only, as a directory read that races a
    /// writer's rename can miss a file.
    hidden_once: std::sync::Mutex<Vec<lsr_core::FileKey>>,
}

impl<S: ObjectStore> ObjectStore for Unlisting<S> {
    type Upload = S::Upload;

    /// Forwards to the store it wraps.
    async fn remove_scratch(&self) -> Result<u64, lsr_core::StoreError> {
        self.inner.remove_scratch().await
    }

    async fn list(
        &self,
        level: lsr_core::Level,
        after: Option<lsr_ltx::TxidRange>,
        limit: lsr_core::PageLimit,
    ) -> Result<lsr_core::Listing, lsr_core::StoreError> {
        let mut listing = self.inner.list(level, after, limit).await?;
        let mut once = self.hidden_once.lock().unwrap();
        listing.files.retain(|file| {
            let hide = once.contains(&file.key);
            once.retain(|key| *key != file.key);
            !hide
        });
        Ok(listing)
    }

    async fn read(
        &self,
        key: &lsr_core::FileKey,
        offset: u64,
        len: lsr_core::ReadLen,
    ) -> Result<Vec<u8>, lsr_core::StoreError> {
        self.inner.read(key, offset, len).await
    }

    async fn created_at(
        &self,
        file: &FileInfo,
    ) -> Result<lsr_core::CreatedAt, lsr_core::StoreError> {
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: lsr_core::ReadLen,
    ) -> Result<(Vec<u8>, lsr_core::CreatedAt), lsr_core::StoreError> {
        self.inner.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &lsr_core::FileKey,
        created_at: Timestamp,
        mode: lsr_core::WriteMode,
        len: Option<u64>,
    ) -> Result<Self::Upload, lsr_core::StoreError> {
        self.inner
            .begin_sized_upload(key, created_at, mode, len)
            .await
    }

    async fn delete(&self, keys: &[lsr_core::FileKey]) -> Result<(), lsr_core::StoreError> {
        self.inner.delete(keys).await
    }
}

/// A dry run whose listing missed one file in the middle (a directory read racing the
/// engine's rename on a file replica) lists again and plans what the restore restores: one
/// listing's gap is not the replica's.
#[test]
fn a_dry_run_whose_listing_missed_a_file_once_plans_the_restore() {
    let mut planned = 0;
    for staged in staged_fixtures() {
        let dir = FsStore::new(staged.replica());
        let inventory = block_on(Inventory::load(&dir)).unwrap();
        let newest = inventory.newest();
        if !matches!(plan(&inventory, KeyTarget::Latest), PlanOutcome::Plan(_)) {
            continue;
        }
        // A level-0 file whose absence leaves a gap, and which is not the newest.
        let Some(hole) = inventory.files().iter().map(|f| f.key).find(|key| {
            key.level().get() == 0
                && Some(key.range().max()) != newest
                && Inventory::from_files(
                    inventory.files().iter().copied().filter(|f| f.key != *key),
                )
                .is_ok_and(|without| {
                    matches!(plan(&without, KeyTarget::Latest), PlanOutcome::Gap { .. })
                })
        }) else {
            continue;
        };
        let store = Unlisting {
            inner: dir,
            hidden_once: std::sync::Mutex::new(vec![hole]),
        };
        let output = staged.output("dry.db");
        let got = block_on(plan_on(&store, &output, how(RestoreTarget::Latest)));
        assert!(matches!(got, Ok(Finished::Planned { .. })), "{got:?}");
        planned += 1;
    }
    assert!(
        planned > 0,
        "no fixture has a level-0 file whose absence is a gap"
    );
}
