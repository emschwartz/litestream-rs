//! Multi-provider soak harness for `lsr replicate` (`just soak-provider <tigris|aws|r2> <hours>`,
//! `just soak-s3`, `just soak-r2`, `just soak-tigris`, `just soak-fs`).
//!
//! A synthetic SQLite writer (the compat workload: inserts, updates, deletes, overflow blobs, a
//! scratch table filled, dropped and VACUUMed, and outside TRUNCATE checkpoints) commits beside
//! `lsr replicate -config`. After each commit the harness waits until the newest uploaded object
//! in the store ends at the live WAL's committed end, measures replication lag, and records a
//! digest of the live database's pages (copied under a read transaction, then checkpointed).
//!
//! On a configurable schedule the harness:
//! - restarts `lsr replicate`, alternating `SIGTERM` (clean drain, exit 0) and `SIGKILL` (abrupt
//!   crash right after a commit);
//! - deletes `.<db>-litestream` while stopped every `LSR_SOAK_FRESH_META_EVERY` restarts to
//!   exercise `_litestream_seq` counter recovery without local metadata;
//! - runs out-of-band restore verification at Latest and at a random compacted/snapshot boundary
//!   inside the retention window, using `lsr restore` and (when a pinned Go binary is built) Go
//!   `litestream restore`, checking page-hash equality and `PRAGMA integrity_check`. A Latest
//!   pair the replicator committed during (its checkpoints write `_litestream_seq`) is retaken;
//! - holds the replicator to the maintenance its config asks for (each compaction level gains,
//!   snapshots appear and expire) and to bounded memory, threads and open files (`upkeep`).
//!
//! Each finding is printed as it is recorded (`FINDING ...`) and asserted after `lsr` stops and the
//! structured JSON summary (`SUMMARY {...}`) is emitted. A run that passes deletes its replica
//! prefix and work directory. One that ends in a finding or a panic keeps both and prints where
//! they are and the command that deletes the prefix (the soak recipe also tells
//! `scripts/provider.sh` to keep it).
//!
//! Environment configuration:
//! - `LSR_SOAK_PROVIDER`: `aws`, `r2`, `tigris`, or `fs` (defaults to `LSR_PROVIDER`).
//! - `LSR_SOAK_HOURS` / `LSR_SOAK_SECS`: run duration (default 72 h; `LSR_SOAK_SECS` overrides).
//! - `LSR_SOAK_CHECK_SECS`: interval between restore checks (default 3600 s).
//! - `LSR_SOAK_RESTART_SECS`: interval between restarts (default 7200 s; `0` disables).
//! - `LSR_SOAK_FRESH_META_EVERY`: delete `.<db>-litestream` every Nth restart (default 3; `0` off).
//! - `LSR_SOAK_GO_VERIFY`: `auto` (default), `required`, or `off`.
//! - `LSR_SOAK_GO_VERIFY_EVERY`: run Go restore every Nth check (default 1).
//! - `LSR_SOAK_FAST_INTERVALS`: `1` or `true` for compressed compaction/snapshot intervals.
//! - `LSR_SOAK_FS_DIR`: optional replica directory when `LSR_SOAK_PROVIDER=fs`.
//! - `LSR_SOAK_SUMMARY_JSON`: optional path to write the structured JSON summary.
//! - `LSR_SOAK_SEED`: optional RNG seed (default `0x50a6_7e57`).

#![expect(
    clippy::arithmetic_side_effects,
    reason = "counts bounded by the soak's commits, restarts, and checks"
)]

use std::collections::BTreeMap;
use std::fmt::Display;
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lsr_compat::{
    GoVersion, PageDigest, SplitMix, Step, Workload, go_binary, hash_pages, integrity_check,
    workspace_root,
};
use lsr_core::needs::{RealBucket, real_bucket};
use lsr_core::{FileInfo, Level, ListedTime, Listing, ObjectStore, PageLimit, ReadLen};
use lsr_ltx::{HEADER_LEN, Header, TxidRange};
use lsr_store_fs::FsStore;
use lsr_store_s3::{ReqwestTransport, S3Credentials, S3Store, SecretString};
use serde_json::json;
use tempfile::TempDir;

mod upkeep;
use upkeep::{Gain, Resources, Snapshot};

/// The longest one commit may take to reach the store before the soak gives up.
const CATCH_UP: Duration = Duration::from_secs(600);
/// How often a Latest check is retaken because the replicator committed during its restores.
const RETAKES: u64 = 5;
/// How often the harness tries a store call of its own before it gives up on that check.
const STORE_TRIES: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloudProvider {
    Aws,
    R2,
    Tigris,
}

impl CloudProvider {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "aws" | "s3" => Ok(Self::Aws),
            "r2" => Ok(Self::R2),
            "tigris" => Ok(Self::Tigris),
            other => Err(format!(
                "unknown cloud provider '{other}' (expected aws, r2, or tigris)"
            )),
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Aws => "aws",
            Self::R2 => "r2",
            Self::Tigris => "tigris",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProviderKind {
    Cloud(CloudProvider),
    Fs,
}

impl ProviderKind {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "fs" | "file" => Ok(Self::Fs),
            other => CloudProvider::parse(other)
                .map(Self::Cloud)
                .map_err(|_err| {
                    format!("unknown soak provider '{other}' (expected aws, r2, tigris, or fs)")
                }),
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Cloud(c) => c.as_str(),
            Self::Fs => "fs",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GoVerify {
    Auto,
    Required,
    Off,
}

impl GoVerify {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "auto" => Ok(Self::Auto),
            "required" => Ok(Self::Required),
            "off" => Ok(Self::Off),
            other => Err(format!(
                "unknown LSR_SOAK_GO_VERIFY '{other}' (expected auto, required, or off)"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestartSignal {
    Term,
    Kill,
}

impl RestartSignal {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Term => "SIGTERM",
            Self::Kill => "SIGKILL",
        }
    }

    const fn kill_flag(self) -> &'static str {
        match self {
            Self::Term => "-TERM",
            Self::Kill => "-KILL",
        }
    }
}

#[derive(Debug, Clone)]
struct SoakConfig {
    duration: Duration,
    check_every: Duration,
    restart_every: Option<Duration>,
    fresh_meta_every: u64,
    go_verify: GoVerify,
    go_verify_every: u64,
    schedule: Schedule,
    seed: u64,
    summary_json: Option<PathBuf>,
    min_commits: u64,
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name).map_or(default, |s| {
        s.parse()
            .unwrap_or_else(|_| panic!("{name}={s} is not a number"))
    })
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |s| {
        s.parse()
            .unwrap_or_else(|_| panic!("{name}={s} is not an integer"))
    })
}

fn env_bool(name: &str, default: bool) -> bool {
    match std::env::var(name).ok().as_deref() {
        Some("1" | "true" | "TRUE" | "yes") => true,
        Some("0" | "false" | "FALSE" | "no") => false,
        Some(other) => panic!("{name}={other} is not a boolean"),
        None => default,
    }
}

impl SoakConfig {
    fn from_env() -> Self {
        let duration = match std::env::var("LSR_SOAK_SECS") {
            Ok(s) => {
                let secs: f64 = s
                    .parse()
                    .unwrap_or_else(|_| panic!("LSR_SOAK_SECS={s} is not a number"));
                Duration::from_secs_f64(secs)
            }
            Err(_) => Duration::from_secs_f64(env_f64("LSR_SOAK_HOURS", 72.0) * 3600.0),
        };
        let check_every = Duration::from_secs_f64(env_f64("LSR_SOAK_CHECK_SECS", 3600.0));
        let restart_secs = env_f64("LSR_SOAK_RESTART_SECS", 7200.0);
        let restart_every = (restart_secs > 0.0).then(|| Duration::from_secs_f64(restart_secs));
        let fresh_meta_every = env_u64("LSR_SOAK_FRESH_META_EVERY", 3);
        let go_verify = std::env::var("LSR_SOAK_GO_VERIFY").map_or(GoVerify::Auto, |s| {
            GoVerify::parse(&s).unwrap_or_else(|e| panic!("{e}"))
        });
        let go_verify_every = env_u64("LSR_SOAK_GO_VERIFY_EVERY", 1).max(1);
        let schedule = if env_bool("LSR_SOAK_FAST_INTERVALS", false) {
            Schedule::FAST
        } else {
            Schedule::PRODUCTION
        };
        let seed = env_u64("LSR_SOAK_SEED", 0x50a6_7e57);
        let summary_json = std::env::var_os("LSR_SOAK_SUMMARY_JSON").map(PathBuf::from);
        let min_commits = env_u64("LSR_SOAK_MIN_COMMITS", 0);
        Self {
            duration,
            check_every,
            restart_every,
            fresh_meta_every,
            go_verify,
            go_verify_every,
            schedule,
            seed,
            summary_json,
            min_commits,
        }
    }
}

/// The cadence the harness writes into `lsr`'s config, and holds its maintenance to.
#[derive(Debug, Clone, Copy)]
struct Schedule {
    levels: [Duration; 3],
    snapshot: Duration,
    retention: Duration,
    l0_retention: Duration,
    l0_check: Duration,
    monitor: Duration,
    checkpoint: Duration,
    sync: Duration,
}

impl Schedule {
    /// A production-like config.
    const PRODUCTION: Self = Self {
        levels: [
            Duration::from_secs(30),
            Duration::from_secs(300),
            Duration::from_secs(1800),
        ],
        snapshot: Duration::from_secs(3600),
        retention: Duration::from_secs(6 * 3600),
        l0_retention: Duration::from_secs(300),
        l0_check: Duration::from_secs(30),
        monitor: Duration::from_secs(1),
        checkpoint: Duration::from_secs(60),
        sync: Duration::from_secs(1),
    };
    /// Compressed, so a run of seconds compacts, snapshots and checkpoints
    /// (`LSR_SOAK_FAST_INTERVALS`).
    const FAST: Self = Self {
        levels: [
            Duration::from_secs(1),
            Duration::from_secs(3),
            Duration::from_secs(10),
        ],
        snapshot: Duration::from_secs(15),
        retention: Duration::from_secs(6 * 3600),
        l0_retention: Duration::from_secs(10),
        l0_check: Duration::from_secs(2),
        monitor: Duration::from_millis(100),
        checkpoint: Duration::from_secs(5),
        sync: Duration::from_millis(100),
    };
}

/// `d` as the config writes a duration.
fn yaml_duration(d: Duration) -> String {
    if d.subsec_nanos() == 0 {
        format!("{}s", d.as_secs())
    } else {
        format!("{}ms", d.as_millis())
    }
}

/// The cloud bucket configuration for `aws`, `r2`, or `tigris`.
struct CloudBucket {
    provider: CloudProvider,
    endpoint: String,
    region: String,
    bucket: String,
    path: String,
    access: String,
    secret: String,
}

impl CloudBucket {
    fn from_real(bucket: RealBucket) -> Self {
        let provider =
            CloudProvider::parse(bucket.provider).expect("real_bucket provider is known");
        Self {
            provider,
            endpoint: bucket.endpoint,
            region: bucket.region,
            bucket: bucket.bucket,
            path: format!("{}/soak", bucket.prefix),
            access: bucket.access,
            secret: bucket.secret,
        }
    }

    fn url(&self) -> String {
        format!("s3://{}/{}", self.bucket, self.path)
    }

    fn store(&self) -> S3Store<ReqwestTransport> {
        let url = match self.provider {
            CloudProvider::Aws => format!("{}?region={}", self.url(), self.region),
            CloudProvider::Tigris => {
                let escaped = self.endpoint.replace(':', "%3A").replace('/', "%2F");
                format!(
                    "{}?endpoint={escaped}&region={}&forcePathStyle=false",
                    self.url(),
                    self.region
                )
            }
            CloudProvider::R2 => {
                let escaped = self.endpoint.replace(':', "%3A").replace('/', "%2F");
                format!(
                    "{}?endpoint={escaped}&region={}&forcePathStyle=true",
                    self.url(),
                    self.region
                )
            }
        };
        let config = lsr_config::s3_config(
            Some(lsr_config::S3Url::parse(&url).expect("url")),
            &lsr_config::S3Overrides::default(),
            &lsr_config::ProcessEnv,
        )
        .expect("config");
        let transport = ReqwestTransport::new(config.deadline()).expect("a TLS provider");
        let credentials =
            S3Credentials::new(self.access.clone(), SecretString::new(self.secret.clone()));
        S3Store::over(config, credentials, transport).expect("store")
    }

    fn replica_yaml(&self, sync_interval: &str) -> String {
        match self.provider {
            // Omit `endpoint` on AWS S3 so both lsr and Go sign for `region` rather than
            // falling back to custom-endpoint us-east-1 signing (D655).
            CloudProvider::Aws => format!(
                "      type: s3
      bucket: {bucket}
      path: {path}
      region: {region}
      sync-interval: {sync_interval}",
                bucket = self.bucket,
                path = self.path,
                region = self.region,
            ),
            CloudProvider::Tigris => format!(
                "      type: s3
      bucket: {bucket}
      path: {path}
      endpoint: {endpoint}
      region: {region}
      force-path-style: false
      sync-interval: {sync_interval}",
                bucket = self.bucket,
                path = self.path,
                endpoint = self.endpoint,
                region = self.region,
            ),
            CloudProvider::R2 => format!(
                "      type: s3
      bucket: {bucket}
      path: {path}
      endpoint: {endpoint}
      region: {region}
      force-path-style: true
      sync-interval: {sync_interval}",
                bucket = self.bucket,
                path = self.path,
                endpoint = self.endpoint,
                region = self.region,
            ),
        }
    }

    fn apply_env(&self, cmd: &mut Command) {
        cmd.env("AWS_ACCESS_KEY_ID", &self.access)
            .env("AWS_SECRET_ACCESS_KEY", &self.secret)
            .env("AWS_REGION", &self.region)
            .env("AWS_EC2_METADATA_DISABLED", "true");
    }
}

enum Target {
    Cloud(CloudBucket),
    Fs { root: PathBuf },
}

impl Target {
    fn from_env(work: &Path) -> Self {
        let requested = std::env::var("LSR_SOAK_PROVIDER")
            .or_else(|_| std::env::var("LSR_PROVIDER"))
            .ok()
            .map(|s| ProviderKind::parse(&s).unwrap_or_else(|e| panic!("{e}")));
        match requested {
            Some(ProviderKind::Fs) => {
                let root = std::env::var_os("LSR_SOAK_FS_DIR")
                    .map_or_else(|| work.join("replica"), PathBuf::from);
                fs::create_dir_all(&root).expect("create fs replica dir");
                Self::Fs { root }
            }
            Some(kind) => {
                let bucket = real_bucket();
                assert_eq!(
                    bucket.provider,
                    kind.as_str(),
                    "LSR_SOAK_PROVIDER={} disagrees with LSR_PROVIDER={}",
                    kind.as_str(),
                    bucket.provider
                );
                Self::Cloud(CloudBucket::from_real(bucket))
            }
            None => Self::Cloud(CloudBucket::from_real(real_bucket())),
        }
    }

    const fn provider(&self) -> ProviderKind {
        match self {
            Self::Cloud(b) => ProviderKind::Cloud(b.provider),
            Self::Fs { .. } => ProviderKind::Fs,
        }
    }

    fn display_prefix(&self) -> String {
        match self {
            Self::Cloud(b) => b.path.clone(),
            Self::Fs { root } => root.display().to_string(),
        }
    }

    const fn poll_interval(&self) -> Duration {
        match self {
            // One LIST and one GET a second: the harness should not be the load it measures.
            Self::Cloud(_) => Duration::from_secs(1),
            Self::Fs { .. } => Duration::from_millis(50),
        }
    }

    fn store(&self) -> Store {
        match self {
            Self::Cloud(b) => Store::S3(b.store()),
            Self::Fs { root } => Store::Fs(FsStore::new(root)),
        }
    }

    fn render_config(&self, db: &Path, schedule: &Schedule) -> String {
        let levels: String = schedule
            .levels
            .iter()
            .map(|&every| format!("  - interval: {}\n", yaml_duration(every)))
            .collect();
        let sync = yaml_duration(schedule.sync);
        let replica = match self {
            Self::Cloud(b) => b.replica_yaml(&sync),
            Self::Fs { root } => format!(
                "      type: file
      path: {root}
      sync-interval: {sync}",
                root = root.display(),
            ),
        };
        format!(
            "levels:
{levels}snapshot:
  interval: {snapshot}
  retention: {retention}
l0-retention: {l0_retention}
l0-retention-check-interval: {l0_check}
dbs:
  - path: {db}
    monitor-interval: {monitor}
    checkpoint-interval: {checkpoint}
    replica:
{replica}
",
            snapshot = yaml_duration(schedule.snapshot),
            retention = yaml_duration(schedule.retention),
            l0_retention = yaml_duration(schedule.l0_retention),
            l0_check = yaml_duration(schedule.l0_check),
            monitor = yaml_duration(schedule.monitor),
            checkpoint = yaml_duration(schedule.checkpoint),
            db = db.display(),
        )
    }

    fn write_config(&self, config: &Path, db: &Path, schedule: &Schedule) {
        let text = self.render_config(db, schedule);
        fs::write(config, text).expect("write the config");
    }

    /// Where the replica is. A cloud bucket is named by its provider only: the AWS one's name
    /// carries the account id.
    fn location(&self) -> String {
        match self {
            Self::Cloud(b) => format!("prefix {}/ of the {} bucket", b.path, b.provider.as_str()),
            Self::Fs { root } => root.display().to_string(),
        }
    }

    /// The one command that deletes the replica, run from the repository's root.
    fn delete_command(&self) -> String {
        match self {
            Self::Cloud(b) => format!(
                "./scripts/provider.sh {} sh -c 'aws s3 rm --recursive \"s3://$LSR_PROVIDER_BUCKET/{}/\" --endpoint-url \"$LSR_PROVIDER_ENDPOINT\"'",
                b.provider.as_str(),
                b.path
            ),
            Self::Fs { root } => format!("rm -rf '{}'", root.display()),
        }
    }

    fn apply_env(&self, cmd: &mut Command) {
        match self {
            Self::Cloud(b) => b.apply_env(cmd),
            Self::Fs { .. } => {}
        }
    }

    /// Runs `lsr restore`, or Go `litestream restore`, of `db` into `out` at `txid` (Latest
    /// when `None`).
    fn restore(
        &self,
        by: Restorer<'_>,
        config: &Path,
        db: &Path,
        out: &Path,
        txid: Option<u64>,
    ) -> (i32, String) {
        let mut cmd = match by {
            Restorer::Lsr => Command::new(env!("CARGO_BIN_EXE_lsr")),
            Restorer::Go(bin) => {
                let mut cmd = Command::new(bin);
                // Go's AWS SDK refuses AWS_CA_BUNDLE with litestream's HTTP client.
                cmd.env_remove("AWS_CA_BUNDLE");
                cmd
            }
        };
        cmd.arg("restore")
            .arg("-config")
            .arg(config)
            .arg("-o")
            .arg(out);
        if let Some(txid) = txid {
            cmd.args(["-txid", &format!("{txid:016x}")]);
        }
        cmd.arg(db);
        self.apply_env(&mut cmd);
        let run = cmd.output().expect("run a restore");
        let code = run.status.code().unwrap_or(-1);
        (code, String::from_utf8_lossy(&run.stderr).into_owned())
    }
}

/// Who restores in a check.
#[derive(Debug, Clone, Copy)]
enum Restorer<'a> {
    Lsr,
    /// Go, with the binary to run.
    Go(&'a Path),
}

impl Restorer<'_> {
    const fn name(self) -> &'static str {
        match self {
            Self::Lsr => "lsr",
            Self::Go(_) => "go",
        }
    }
}

/// `lsr`, then Go when this check runs it.
fn restorers(go: Option<&Path>) -> impl Iterator<Item = Restorer<'_>> {
    std::iter::once(Restorer::Lsr).chain(go.map(Restorer::Go))
}

/// What one restore gave.
#[derive(Debug)]
enum Restored {
    /// The pages recorded for the transaction, this many of them.
    Same(u32),
    /// A sound database with other pages, this many of them.
    Differ(u32),
    /// No sound database: the restore failed, or what it wrote did.
    Failed(String),
}

/// One restore a check made; `Soak::judge` says what it counts for.
struct Attempt<'a> {
    by: Restorer<'a>,
    got: Restored,
    took: Duration,
}

enum Store {
    S3(S3Store<ReqwestTransport>),
    Fs(FsStore),
}

/// Runs one store call on a runtime of its own, as `lsr` runs its commands.
fn call<T: Send, E: Display + Send>(
    future: impl Future<Output = Result<T, E>> + Send,
) -> Result<T, String> {
    match lsr_replica::block_on(future) {
        Ok(done) => done.map_err(|e| e.to_string()),
        Err(e) => Err(format!("no runtime: {e}")),
    }
}

impl Store {
    fn page(&self, level: Level, after: Option<TxidRange>) -> Result<Listing, String> {
        match self {
            Self::S3(s) => call(s.list(level, after, PageLimit::MAX)),
            Self::Fs(s) => call(s.list(level, after, PageLimit::MAX)),
        }
    }

    fn try_read(&self, key: &lsr_core::FileKey, offset: u64, len: ReadLen) -> Option<Vec<u8>> {
        let read = match self {
            Self::S3(s) => call(s.read(key, offset, len)),
            Self::Fs(s) => call(s.read(key, offset, len)),
        };
        read.ok()
    }

    fn delete(&self, keys: &[lsr_core::FileKey]) -> Result<(), String> {
        match self {
            Self::S3(s) => call(s.delete(keys)),
            Self::Fs(s) => call(s.delete(keys)),
        }
    }
}

/// `op` tried up to `STORE_TRIES` times, the wait doubling from `pause`; `None`, with a note,
/// when the last try fails too. The harness's own calls never panic: one failed request must not
/// throw away a run of days.
#[expect(
    clippy::disallowed_methods,
    reason = "a failed store call waits before its next try"
)]
fn retried<T>(what: &str, pause: Duration, mut op: impl FnMut() -> Result<T, String>) -> Option<T> {
    let mut wait = pause;
    for left in (0..STORE_TRIES).rev() {
        match op() {
            Ok(done) => return Some(done),
            Err(e) if left == 0 => eprintln!("STORE {what} failed {STORE_TRIES} times: {e}"),
            Err(_) => {
                std::thread::sleep(wait);
                wait = wait.saturating_mul(2);
            }
        }
    }
    None
}

/// Every object of one level, and how many names there are not LTX files; `None` when a page of
/// the listing kept failing.
fn list_level(store: &Store, level: Level, pause: Duration) -> Option<(Vec<FileInfo>, usize)> {
    let what = format!("list level {level}");
    let (mut files, mut skipped, mut after) = (Vec::new(), 0, None);
    loop {
        let page = retried(&what, pause, || store.page(level, after))?;
        files.extend(page.files);
        skipped += page.skipped;
        match page.next {
            Some(next) => after = Some(next),
            None => return Some((files, skipped)),
        }
    }
}

/// The last transaction any of `files` holds, 0 when there are none.
fn last_txid(files: &[FileInfo]) -> u64 {
    files
        .iter()
        .map(|f| f.key.range().max().get())
        .max()
        .unwrap_or(0)
}

/// The newest transaction the replica holds on any level; `None` when a level could not be listed.
fn newest_txid(store: &Store, pause: Duration) -> Option<u64> {
    Level::ALL.into_iter().try_fold(0, |newest, level| {
        let (files, _) = list_level(store, level, pause)?;
        Some(last_txid(&files).max(newest))
    })
}

/// How long ago the listing says `file` was written.
#[expect(
    clippy::disallowed_methods,
    reason = "a listed object's age is against the real clock"
)]
fn age(file: &FileInfo) -> Duration {
    let written = match file.listed {
        ListedTime::Created(created) => created.at(),
        ListedTime::LastModified(at) => at,
    };
    let written = Duration::from_millis(u64::try_from(written.unix_millis()).unwrap_or(0));
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .saturating_sub(written)
}

fn resolve_go_binary(mode: GoVerify) -> Option<PathBuf> {
    match mode {
            GoVerify::Off => None,
            GoVerify::Auto => go_binary(GoVersion::Head)
                .or_else(|_| go_binary(GoVersion::V0_5_18))
                .ok(),
            GoVerify::Required => Some(
                go_binary(GoVersion::Head)
                    .or_else(|_| go_binary(GoVersion::V0_5_18))
                    .expect("LSR_SOAK_GO_VERIFY=required, but no pinned Go binary is built (run ./scripts/build-go-litestream.sh pinned)"),
            ),
        }
}

/// The newest file of one level; `None` when it has none, or could not be listed.
fn newest_on(store: &Store, level: Level) -> Option<FileInfo> {
    let mut newest: Option<FileInfo> = None;
    let mut after = None;
    loop {
        // One try: the caller polls until its own deadline.
        let page = store.page(level, after).ok()?;
        for f in page.files {
            if newest
                .as_ref()
                .is_none_or(|n| f.key.range().max() > n.key.range().max())
            {
                newest = Some(f);
            }
        }
        match page.next {
            Some(next) => after = Some(next),
            None => return newest,
        }
    }
}

/// The live WAL's salts and committed frame count: a replicator commit changes them.
type WalMark = ((u32, u32), u64);

/// The transaction the store reached when its newest uploaded object ends at the live WAL's
/// committed end, in the same WAL generation, with the WAL mark it matched; `None` while it has
/// not. A new replica's first transaction goes straight to the snapshot level, as Go's does, so
/// that level is read while level 0 is empty.
fn caught_up(store: &Store, wl: &Workload, db: &Path) -> Option<(u64, WalMark)> {
    let newest = newest_on(store, Level::ZERO).or_else(|| newest_on(store, Level::SNAPSHOT))?;
    let len = ReadLen::new(u32::try_from(HEADER_LEN).ok()?)?;
    let bytes = store.try_read(&newest.key, 0, len)?;
    if bytes.len() < HEADER_LEN {
        return None;
    }
    let header = Header::decode(bytes[..HEADER_LEN].try_into().unwrap()).ok()?;
    let mark @ (salts, frames) = wal_mark(wl, db)?;
    let end = frames * (u64::from(wl.page_size()) + 24) + 32;
    let wal = header.fields().wal?;
    (wal.salts() == salts && wal.offset() + wal.size() == end)
        .then(|| (newest.key.range().max().get(), mark))
}

/// The pages SQLite would read now: a copy of the database and its WAL taken under a
/// read transaction (no checkpoint can reset the WAL meanwhile), checkpointed into the
/// copy's main file and hashed.
fn live_pages(db: &Path, scratch: &Path) -> PageDigest {
    let copy = scratch.join("live.db");
    remove(&copy);
    let reader = rusqlite::Connection::open(db).expect("open a reader");
    reader.execute_batch("BEGIN").expect("begin");
    let _n: i64 = reader
        .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))
        .expect("read");
    fs::copy(db, &copy).expect("copy the database");
    let wal = db.with_extension("db-wal");
    if wal.exists() {
        fs::copy(&wal, copy.with_extension("db-wal")).expect("copy the WAL");
    }
    reader.execute_batch("COMMIT").expect("end the read");
    drop(reader);
    let conn = rusqlite::Connection::open(&copy).expect("open the copy");
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .expect("checkpoint the copy");
    drop(conn);
    hash_pages(&copy).expect("hash the copy")
}

/// The steady mix, with a VACUUM cycle and an outside checkpoint now and then.
fn steady(i: u64) -> Vec<Option<Step>> {
    match (i % 600, i % 8) {
        (100, _) => vec![Some(Step::FillScratch(500))],
        (400, _) => vec![Some(Step::DropScratch), Some(Step::Vacuum)],
        (_, 0) => vec![Some(Step::Insert(60))],
        (_, 1) => vec![Some(Step::Update(40))],
        (_, 2) => vec![Some(Step::Delete(55))],
        (_, 3) => vec![Some(Step::Blob(3))],
        _ => vec![None],
    }
}

/// What one acknowledged commit left: a digest of its pages and when it was acknowledged.
struct Acked {
    digest: u64,
    pages: u32,
    at: Instant,
}

/// A short digest of every page hash; two databases with equal digests have equal pages.
fn digest(pages: &PageDigest) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    pages.page_size.hash(&mut h);
    pages.page_hashes.hash(&mut h);
    h.finish()
}

fn wal_mark(wl: &Workload, db: &Path) -> Option<WalMark> {
    let mut head = [0u8; 32];
    fs::File::open(db.with_extension("db-wal"))
        .and_then(|mut f| f.read_exact(&mut head))
        .ok()?;
    let salts = (
        u32::from_be_bytes(head[16..20].try_into().unwrap()),
        u32::from_be_bytes(head[20..24].try_into().unwrap()),
    );
    Some((salts, wl.wal_frames().ok()?))
}

/// Resident memory, threads and open files of one process, from ps and lsof.
fn resources(pid: u32) -> Resources {
    let pid = pid.to_string();
    let count = |cmd: &str, args: &[&str]| {
        let out = Command::new(cmd).args(args).output().ok()?;
        // A live process has each of these, so a zero is a tool that could not look.
        String::from_utf8_lossy(&out.stdout)
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|&n| n > 0)
    };
    let threads = if Path::new("/proc").exists() {
        format!("ls /proc/{pid}/task | wc -l")
    } else {
        format!("ps -M -p {pid} | tail -n +2 | wc -l")
    };
    let files = format!("lsof -p {pid} 2>/dev/null | tail -n +2 | wc -l");
    Resources {
        rss_kib: count("ps", &["-o", "rss=", "-p", &pid]),
        threads: count("sh", &["-c", &threads]),
        files: count("sh", &["-c", &files]),
    }
}

#[derive(Debug, Default)]
struct Stats {
    commits: u64,
    restarts: u64,
    sigterm_restarts: u64,
    sigkill_restarts: u64,
    fresh_meta_restarts: u64,
    lsr_restores: u64,
    lsr_restores_passed: u64,
    go_restores: u64,
    go_restores_passed: u64,
    retakes: u64,
    lag_samples: u64,
    lag_total_ms: u64,
    lag_max_ms: u64,
}

impl Stats {
    fn record_lag(&mut self, elapsed: Duration) {
        let ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        self.lag_samples += 1;
        self.lag_total_ms = self.lag_total_ms.saturating_add(ms);
        self.lag_max_ms = self.lag_max_ms.max(ms);
    }

    fn mean_lag_ms(&self) -> u64 {
        self.lag_total_ms.checked_div(self.lag_samples).unwrap_or(0)
    }
}

struct Summary {
    provider: ProviderKind,
    prefix: String,
    elapsed_secs: f64,
    head_txid: u64,
    stats: Stats,
    go_binary: Option<String>,
    log_warnings: usize,
    /// Objects left under the prefix; `None` when it was kept, or could not be listed.
    cleanup_left: Option<usize>,
    /// The work directory, when it was kept.
    kept: Option<String>,
    findings: Vec<String>,
}

impl Summary {
    fn to_json(&self) -> serde_json::Value {
        json!({
            "provider": self.provider.as_str(),
            "prefix": self.prefix,
            "elapsed_secs": (self.elapsed_secs * 100.0).round() / 100.0,
            "commits": self.stats.commits,
            "head_txid": format!("{:016x}", self.head_txid),
            "restarts": {
                "total": self.stats.restarts,
                "sigterm": self.stats.sigterm_restarts,
                "sigkill": self.stats.sigkill_restarts,
                "fresh_meta": self.stats.fresh_meta_restarts,
            },
            "restores": {
                "lsr_total": self.stats.lsr_restores,
                "lsr_passed": self.stats.lsr_restores_passed,
                "go_total": self.stats.go_restores,
                "go_passed": self.stats.go_restores_passed,
                "go_binary": self.go_binary,
                "retaken": self.stats.retakes,
            },
            "lag_ms": {
                "samples": self.stats.lag_samples,
                "max": self.stats.lag_max_ms,
                "mean": self.stats.mean_lag_ms(),
            },
            "log_warnings": self.log_warnings,
            "cleanup_left": self.cleanup_left,
            "kept_work_dir": self.kept,
            "findings": self.findings,
        })
    }
}

struct Soak<'a> {
    /// Kept, not deleted, when the run ends in a finding or a panic.
    work: &'a mut TempDir,
    target: Target,
    store: Store,
    cfg: SoakConfig,
    wl: Workload,
    db: PathBuf,
    config_path: PathBuf,
    meta_dir: PathBuf,
    scratch: PathBuf,
    log: PathBuf,
    go_bin: Option<PathBuf>,
    child: Child,
    rng: SplitMix,
    stats: Stats,
    began: Instant,
    last: u64,
    /// Every acknowledged transaction inside the retention window, by TXID.
    acked: BTreeMap<u64, Acked>,
    findings: Vec<String>,
    /// Warning lines of the log already printed.
    warned: usize,
    /// When each compaction level last gained a file.
    gains: [Option<Gain>; 3],
    /// The first reading of `lsr`'s memory, threads and open files.
    first: Resources,
    ended: Option<Ending>,
}

/// How a soak left its replica and work directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// After a finding or a panic: both kept, and their places printed.
    Kept,
    /// The run prefix was deleted: the objects left, or `None` when it could not be listed.
    Cleaned(Option<usize>),
}

fn spawn_lsr(target: &Target, config: &Path, log: &Path) -> Child {
    let out = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
        .expect("open log");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_lsr"));
    cmd.args(["replicate", "-config"])
        .arg(config)
        .stdout(Stdio::from(out.try_clone().expect("clone log handle")))
        .stderr(Stdio::from(out));
    target.apply_env(&mut cmd);
    cmd.spawn().expect("start lsr replicate")
}

impl Soak<'_> {
    /// Records a finding and prints it at once: a run of days is read while it runs.
    fn finding(&mut self, message: String) {
        let message = message.replace('\n', " | ");
        eprintln!("FINDING {message}");
        self.findings.push(message);
    }

    /// Applies one workload step to SQLite without waiting for catch-up.
    fn write_only(&mut self, step: Option<Step>) {
        match step {
            Some(step) => self.wl.apply(step).expect("step"),
            None => self.wl.touch().expect("touch"),
        }
        self.stats.commits += 1;
    }

    /// One commit, acknowledged in the store and hashed.
    fn commit(&mut self, step: Option<Step>) {
        self.write_only(step);
        self.record();
    }

    /// Waits until the store holds everything the WAL has committed, records the transaction it
    /// reached and returns the WAL mark it matched.
    #[expect(
        clippy::disallowed_methods,
        reason = "a commit's catch-up has a deadline and lag measurement"
    )]
    fn acknowledge(&mut self) -> WalMark {
        let started = Instant::now();
        let deadline = started + CATCH_UP;
        let poll = self.target.poll_interval();
        loop {
            if let Some((txid, mark)) = caught_up(&self.store, &self.wl, &self.db) {
                self.stats.record_lag(started.elapsed());
                self.last = txid;
                return mark;
            }
            if let Ok(Some(status)) = self.child.try_wait() {
                panic!("lsr replicate exited: {status}: {}", tail(&self.log));
            }
            assert!(
                Instant::now() < deadline,
                "no catch-up in {CATCH_UP:?}: {}",
                tail(&self.log)
            );
            std::thread::sleep(poll);
        }
    }

    /// Acknowledges the head and records its pages. Retakes the copy if the WAL is no longer the
    /// one the store was matched against: a replicator commit moved it.
    #[expect(
        clippy::disallowed_methods,
        reason = "an entry's age bounds the window"
    )]
    fn record(&mut self) {
        loop {
            let matched = self.acknowledge();
            let pages = live_pages(&self.db, &self.scratch);
            if wal_mark(&self.wl, &self.db) == Some(matched) {
                self.acked.insert(
                    self.last,
                    Acked {
                        digest: digest(&pages),
                        pages: pages.page_count,
                        at: Instant::now(),
                    },
                );
                return;
            }
            eprintln!(
                "RECORD retaken: the WAL moved during the copy at {:x}",
                self.last
            );
        }
    }

    /// The page digest and count recorded for `txid`.
    fn acked_pages(&self, txid: u64) -> (u64, u32) {
        self.acked
            .get(&txid)
            .map(|a| (a.digest, a.pages))
            .expect("an acknowledged transaction")
    }

    /// Creates `scratch` again after a cycle dropped it, so the next cycle can fill it.
    fn recreate_scratch(&mut self) {
        let conn = rusqlite::Connection::open(&self.db).expect("open");
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS scratch(id INTEGER PRIMARY KEY, filler TEXT NOT NULL)",
        )
        .expect("create scratch");
        drop(conn);
        self.acknowledge();
    }

    /// An application checkpoint through its own connection.
    fn outside_checkpoint(&mut self) {
        let conn = rusqlite::Connection::open(&self.db).expect("open");
        let (busy, _, _): (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .expect("checkpoint");
        drop(conn);
        eprintln!("CHECKPOINT outside truncate busy={busy}");
        self.commit(None);
    }

    /// Stops `lsr replicate` with `SIGTERM` or `SIGKILL`, optionally deletes the local meta
    /// directory (`fresh_meta`), restarts `lsr`, and verifies catch-up on a new commit.
    fn restart(&mut self) {
        let index = self.stats.restarts + 1;
        let signal = if self.stats.restarts.is_multiple_of(2) {
            RestartSignal::Term
        } else {
            RestartSignal::Kill
        };
        let fresh_meta =
            self.cfg.fresh_meta_every > 0 && index.is_multiple_of(self.cfg.fresh_meta_every);
        // On SIGKILL, write an unsynced commit right before killing so crash recovery runs
        // with live WAL frames not yet uploaded.
        if signal == RestartSignal::Kill {
            self.write_only(Some(Step::Insert(5)));
        }
        let pid = self.child.id().to_string();
        let sent = Command::new("kill")
            .args([signal.kill_flag(), &pid])
            .status();
        if sent.is_err() {
            drop(self.child.kill());
        }
        let status = self.child.wait().expect("wait for restarted lsr");
        if signal == RestartSignal::Term && !status.success() {
            self.finding(format!(
                "restart #{index} (SIGTERM): non-zero exit {status}: {}",
                tail(&self.log)
            ));
        }
        if fresh_meta && self.meta_dir.exists() {
            fs::remove_dir_all(&self.meta_dir).expect("remove meta dir");
        }
        eprintln!(
            "RESTART #{index}: signal={} exit={status} fresh_meta={fresh_meta}",
            signal.as_str()
        );
        self.child = spawn_lsr(&self.target, &self.config_path, &self.log);
        self.stats.restarts += 1;
        match signal {
            RestartSignal::Term => self.stats.sigterm_restarts += 1,
            RestartSignal::Kill => self.stats.sigkill_restarts += 1,
        }
        if fresh_meta {
            self.stats.fresh_meta_restarts += 1;
        }
        // Write a touch commit so `caught_up` verifies the restarted replicator is actively
        // syncing new WAL frames (even if recovery took a fresh snapshot).
        self.commit(None);
    }

    /// Restores at `txid` (Latest when `None`) and compares with the pages of digest `want`.
    #[expect(
        clippy::disallowed_methods,
        reason = "the soak measures real restore time"
    )]
    fn restore<'r>(&self, by: Restorer<'r>, txid: Option<u64>, want: u64) -> Attempt<'r> {
        let out = self.scratch.join(format!("restored-{}.db", by.name()));
        remove(&out);
        let started = Instant::now();
        let (code, stderr) = self
            .target
            .restore(by, &self.config_path, &self.db, &out, txid);
        let took = started.elapsed();
        let got = if code == 0 {
            match integrity_check(&out).and_then(|()| hash_pages(&out)) {
                Ok(pages) if digest(&pages) == want => Restored::Same(pages.page_count),
                Ok(pages) => Restored::Differ(pages.page_count),
                Err(e) => Restored::Failed(format!("restored database: {e}")),
            }
        } else {
            Restored::Failed(format!("restore exit {code}: {}", stderr.trim()))
        };
        remove(&out);
        Attempt { by, got, took }
    }

    /// Counts one restore and records its finding. `head` is the replica's head when the restore
    /// was judged, listed for a mismatch.
    fn judge(&mut self, label: &str, attempt: &Attempt<'_>, want_pages: u32, head: Option<u64>) {
        let name = attempt.by.name();
        let (total, passed) = match attempt.by {
            Restorer::Lsr => (
                &mut self.stats.lsr_restores,
                &mut self.stats.lsr_restores_passed,
            ),
            Restorer::Go(_) => (
                &mut self.stats.go_restores,
                &mut self.stats.go_restores_passed,
            ),
        };
        *total += 1;
        match &attempt.got {
            Restored::Same(pages) => {
                *passed += 1;
                eprintln!(
                    "CHECK {label} ({name}): same pages ({pages} pages) in {:.2} s",
                    attempt.took.as_secs_f64()
                );
            }
            Restored::Differ(pages) => {
                let head = head.map_or_else(|| "unlisted".to_owned(), |h| format!("{h:x}"));
                self.finding(format!(
                    "{label} ({name}): {pages} pages restored, {want_pages} expected, pages differ (the replica's head was {head} when judged)"
                ));
            }
            Restored::Failed(why) => self.finding(format!("{label} ({name}): {why}")),
        }
    }

    /// Restores Latest with `lsr`, then Go, and compares both with the head just recorded. The
    /// replicator keeps committing on its own (a timed checkpoint writes `_litestream_seq`), so a
    /// restore can see a later transaction than the one recorded. Transactions only rise: a head
    /// unchanged after both restores means both saw the recorded one; otherwise it is recorded and
    /// restored again. `between` runs between the record and the restores, for a test's commit.
    fn check_latest(
        &mut self,
        check_num: u64,
        go: Option<&Path>,
        mut between: impl FnMut(&mut Self),
    ) -> Option<Duration> {
        for take in 0..=RETAKES {
            if take > 0 {
                self.stats.retakes += 1;
                eprintln!("CHECK retaken: the replicator committed during the restores");
            }
            self.record();
            let head = self.last;
            let (want, pages) = self.acked_pages(head);
            between(self);
            let attempts: Vec<_> = restorers(go)
                .map(|by| self.restore(by, None, want))
                .collect();
            let took = attempts.first().map(|a| a.took);
            let now = newest_txid(&self.store, self.target.poll_interval());
            let label = format!("check {check_num} latest {head:x}");
            for attempt in &attempts {
                // A restore that failed is a finding whatever the head did.
                if now == Some(head) || matches!(attempt.got, Restored::Failed(_)) {
                    self.judge(&label, attempt, pages, now);
                } else {
                    let name = attempt.by.name();
                    eprintln!("CHECK {label} ({name}): not judged: {:?}", attempt.got);
                }
            }
            match now {
                Some(now) if now == head => return took,
                Some(now) => eprintln!("CHECK {label}: the replica's head is now {now:x}"),
                None => {
                    eprintln!("CHECK {label}: skipped, the replica's head could not be listed");
                    return took;
                }
            }
        }
        self.finding(format!(
            "check {check_num} latest: the replica's head never held still over {RETAKES} retakes"
        ));
        None
    }

    /// Restores a random compacted-file or snapshot end the soak acknowledged inside the
    /// retention window.
    fn check_boundary(&mut self, check_num: u64, go: Option<&Path>) -> Option<Duration> {
        let an_hour_inside = Duration::from_secs(3600);
        let window = self.cfg.schedule.retention.saturating_sub(an_hour_inside);
        self.acked.retain(|_, a| a.at.elapsed() < window);
        let Some(ends) = self.boundaries() else {
            eprintln!("CHECK {check_num}: no boundary restore, the replica could not be listed");
            return None;
        };
        let pool: Vec<u64> = ends
            .into_iter()
            .filter(|t| self.acked.contains_key(t) && *t != self.last)
            .collect();
        let Some(len) = u64::try_from(pool.len()).ok().filter(|&n| n > 0) else {
            eprintln!("CHECK {check_num}: no compacted boundary acknowledged yet");
            return None;
        };
        let txid = pool[usize::try_from(self.rng.below(len)).unwrap()];
        let (want, pages) = self.acked_pages(txid);
        let label = format!("check {check_num} txid {txid:x} of {len}");
        let mut took = None;
        for by in restorers(go) {
            let attempt = self.restore(by, Some(txid), want);
            let head = matches!(attempt.got, Restored::Differ(_))
                .then(|| newest_txid(&self.store, self.target.poll_interval()))
                .flatten();
            self.judge(&label, &attempt, pages, head);
            took.get_or_insert(attempt.took);
        }
        took
    }

    /// TXIDs a replica promises to restore exactly: the ends of files on compacted levels
    /// and snapshots, as listed now; `None` when a level could not be listed.
    fn boundaries(&self) -> Option<Vec<u64>> {
        let mut ends = Vec::new();
        for level in Level::ALL.into_iter().filter(|&l| l != Level::ZERO) {
            let (files, _) = list_level(&self.store, level, self.target.poll_interval())?;
            ends.extend(files.iter().map(|f| f.key.range().max().get()));
        }
        Some(ends)
    }

    /// Holds the replicator to the maintenance its config asks for, from what the replica lists.
    /// Snapshots are judged from the second check on.
    fn check_upkeep(&mut self, check_num: u64) {
        let schedule = self.cfg.schedule;
        let pause = self.target.poll_interval();
        let at = self.began.elapsed();
        let mut findings = Vec::new();
        let levels = Level::ALL.into_iter().skip(1).zip(schedule.levels);
        for ((level, every), gain) in levels.zip(&mut self.gains) {
            match list_level(&self.store, level, pause) {
                Some((files, _)) => findings.extend(upkeep::level(
                    gain,
                    level,
                    every,
                    at,
                    self.last,
                    last_txid(&files),
                )),
                None => eprintln!("CHECK {check_num}: level {level} not judged, unlisted"),
            }
        }
        if check_num > 1 {
            match list_level(&self.store, Level::SNAPSHOT, pause) {
                Some((files, _)) => {
                    let listed: Vec<_> = files
                        .iter()
                        .map(|f| Snapshot {
                            txid: f.key.range().max().get(),
                            age: age(f),
                        })
                        .collect();
                    let (every, retention) = (schedule.snapshot, schedule.retention);
                    findings.extend(upkeep::snapshots(every, retention, at, &listed));
                }
                None => eprintln!("CHECK {check_num}: snapshots not judged, unlisted"),
            }
        }
        for finding in findings {
            self.finding(finding);
        }
    }

    /// Reads `lsr`'s memory, threads and open files and holds them to the first reading.
    fn check_resources(&mut self) -> Resources {
        let now = resources(self.child.id());
        for finding in now.outgrown(self.first) {
            self.finding(finding);
        }
        self.first = self.first.or(now);
        now
    }

    /// Prints the log's new warning lines, at most 20, and returns how many there are in all.
    fn print_warnings(&mut self) -> usize {
        let log = fs::read_to_string(&self.log).unwrap_or_default();
        let warned: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("WARN") || l.contains("ERROR") || l.contains("degraded"))
            .collect();
        for line in warned.iter().skip(self.warned).take(20) {
            eprintln!("LSR {line}");
        }
        self.warned = warned.len();
        self.warned
    }

    fn check(&mut self, check_num: u64) {
        let go = self
            .go_bin
            .clone()
            .filter(|_| check_num.is_multiple_of(self.cfg.go_verify_every));
        let latest = self.check_latest(check_num, go.as_deref(), |_| {});
        let target = self.check_boundary(check_num, go.as_deref());
        self.check_upkeep(check_num);
        let warnings = self.print_warnings();
        let resources = self.check_resources();
        let seconds = |took: Option<Duration>| {
            took.map_or_else(
                || "none".to_owned(),
                |t| format!("{:.2} s", t.as_secs_f64()),
            )
        };
        eprintln!(
            "CHECK {check_num}: commits {} restarts {} head {:x} acked {} | restore latest {} target {} | lsr {resources} | log warnings {warnings} | findings {}",
            self.stats.commits,
            self.stats.restarts,
            self.last,
            self.acked.len(),
            seconds(latest),
            seconds(target),
            self.findings.len()
        );
    }

    /// Stops `lsr`, then deletes the run prefix, or, after a finding or a panic, keeps it and the
    /// work directory and prints where they are. It runs in `Drop`, during an unwind too, so
    /// nothing here panics.
    fn finish(&mut self) -> Ending {
        if let Some(ended) = self.ended {
            return ended;
        }
        self.stop_lsr();
        let ended = if std::thread::panicking() || !self.findings.is_empty() {
            self.work.disable_cleanup(true);
            eprintln!(
                "EVIDENCE kept: the database, meta directory and lsr.log in {}",
                self.work.path().display()
            );
            eprintln!("EVIDENCE kept: the replica at {}", self.target.location());
            eprintln!(
                "EVIDENCE delete the replica with: {}",
                self.target.delete_command()
            );
            Ending::Kept
        } else {
            let left = delete_all(&self.store, self.target.poll_interval());
            eprintln!(
                "CLEANUP {} objects left under {}",
                left.map_or_else(|| "an unknown number of".to_owned(), |n| n.to_string()),
                self.target.display_prefix()
            );
            Ending::Cleaned(left)
        };
        self.ended = Some(ended);
        ended
    }

    fn stop_lsr(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let sent = Command::new("kill")
                .args(["-INT", &self.child.id().to_string()])
                .status();
            if sent.is_err() {
                drop(self.child.kill());
            }
        }
        match self.child.wait() {
            Ok(status) => eprintln!("STOP lsr replicate: {status}; {}", tail(&self.log)),
            Err(e) => eprintln!("STOP lsr replicate: no exit status: {e}"),
        }
    }
}

/// Removes a database file the soak made, and the -wal and -shm SQLite leaves beside it.
fn remove(path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let file = PathBuf::from(format!("{}{suffix}", path.display()));
        if file.exists() {
            fs::remove_file(&file).expect("remove a scratch file");
        }
    }
}

/// Stops the replicator when the soak ends, passed or not, so a panic leaves no process
/// behind; `Soak::finish` says what else goes.
impl Drop for Soak<'_> {
    fn drop(&mut self) {
        self.finish();
    }
}

fn tail(log: &Path) -> String {
    let text = fs::read_to_string(log).unwrap_or_default();
    let lines: Vec<&str> = text.lines().rev().take(10).collect();
    lines.into_iter().rev().collect::<Vec<_>>().join(" | ")
}

/// Deletes every object under the replica's prefix; returns how many are left, or `None` when
/// the prefix could not be listed.
fn delete_all(store: &Store, pause: Duration) -> Option<usize> {
    for level in Level::ALL {
        let Some((files, _)) = list_level(store, level, pause) else {
            continue;
        };
        let keys: Vec<_> = files.iter().map(|f| f.key).collect();
        for chunk in keys.chunks(500) {
            // A delete that keeps failing shows in the count below.
            retried("delete", pause, || store.delete(chunk));
        }
    }
    Level::ALL
        .into_iter()
        .map(|level| list_level(store, level, pause).map(|(files, skipped)| files.len() + skipped))
        .sum()
}

#[expect(
    clippy::disallowed_methods,
    reason = "a soak runs for a wall-clock length"
)]
fn start(target: Target, cfg: SoakConfig, work: &mut TempDir) -> Soak<'_> {
    let dir = work.path().to_path_buf();
    let db = dir.join("app.db");
    let config_path = dir.join("litestream.yml");
    let meta_dir = dir.join(".app.db-litestream");
    target.write_config(&config_path, &db, &cfg.schedule);
    let wl = Workload::create(&db, 4096, 0x50_a6).expect("workload");
    let log = dir.join("lsr.log");
    let go_bin = resolve_go_binary(cfg.go_verify);
    let store = target.store();
    let scratch = dir.join("scratch");
    fs::create_dir_all(&scratch).expect("scratch");
    let seed = cfg.seed;
    let child = spawn_lsr(&target, &config_path, &log);
    Soak {
        work,
        target,
        store,
        cfg,
        wl,
        db,
        config_path,
        meta_dir,
        scratch,
        log,
        go_bin,
        child,
        rng: SplitMix::new(seed),
        stats: Stats::default(),
        began: Instant::now(),
        last: 0,
        acked: BTreeMap::new(),
        findings: Vec::new(),
        warned: 0,
        gains: [None; 3],
        first: Resources::default(),
        ended: None,
    }
}

/// Runs the full soak loop and returns its structured summary after stopping `lsr` and cleaning up
/// or keeping the evidence.
#[expect(
    clippy::disallowed_methods,
    reason = "a soak runs for a wall-clock length"
)]
fn run_soak(target: Target, cfg: SoakConfig, work: &mut TempDir) -> Summary {
    let summary_path = cfg.summary_json.clone();
    let mut soak = start(target, cfg, work);
    eprintln!(
        "SOAK provider={} duration={:?} check_every={:?} restart_every={:?} fresh_meta_every={} go_bin={} prefix={}",
        soak.target.provider().as_str(),
        soak.cfg.duration,
        soak.cfg.check_every,
        soak.cfg.restart_every,
        soak.cfg.fresh_meta_every,
        soak.go_bin
            .as_ref()
            .map_or_else(|| "none".to_owned(), |p| p.display().to_string()),
        soak.target.display_prefix()
    );
    let mut next_check = soak.began + soak.cfg.check_every;
    let mut next_restart = soak.cfg.restart_every.map(|d| soak.began + d);
    let mut check_num = 0u64;
    let mut i = 0u64;
    while soak.began.elapsed() < soak.cfg.duration || soak.stats.commits < soak.cfg.min_commits {
        for step in steady(i) {
            soak.commit(step);
        }
        if i % 600 == 400 {
            soak.recreate_scratch();
        }
        if i % 97 == 50 {
            soak.outside_checkpoint();
        }
        i += 1;
        let now = Instant::now();
        if let Some(at) = next_restart
            && now >= at
        {
            soak.restart();
            let interval = soak.cfg.restart_every.expect("restart interval");
            next_restart = Some(Instant::now() + interval);
        }
        if now >= next_check {
            check_num += 1;
            soak.check(check_num);
            next_check = Instant::now() + soak.cfg.check_every;
        }
    }
    soak.check(check_num + 1);
    let elapsed_secs = soak.began.elapsed().as_secs_f64();
    let (cleanup_left, kept) = match soak.finish() {
        Ending::Cleaned(left) => (left, None),
        Ending::Kept => (None, Some(soak.work.path().display().to_string())),
    };
    let summary = Summary {
        provider: soak.target.provider(),
        prefix: soak.target.display_prefix(),
        elapsed_secs,
        head_txid: soak.last,
        stats: std::mem::take(&mut soak.stats),
        go_binary: soak.go_bin.as_ref().map(|p| p.display().to_string()),
        log_warnings: soak.warned,
        cleanup_left,
        kept,
        findings: std::mem::take(&mut soak.findings),
    };
    drop(soak);
    let json = summary.to_json();
    let serialized = serde_json::to_string(&json).expect("serialize summary");
    eprintln!("SUMMARY {serialized}");
    if let Some(path) = summary_path {
        let pretty = serde_json::to_string_pretty(&json).expect("serialize summary");
        fs::write(path, pretty).expect("write summary json");
    }
    summary
}

#[test]
#[ignore = "needs a real provider or LSR_SOAK_PROVIDER=fs (just soak-provider / soak-s3 / soak-r2 / soak-tigris / soak-fs)"]
fn lsr_replicate_soaks_against_provider() {
    let cfg = SoakConfig::from_env();
    let mut work = tempfile::tempdir().expect("tempdir");
    let target = Target::from_env(work.path());
    let summary = run_soak(target, cfg, &mut work);
    assert!(
        summary.findings.is_empty(),
        "findings: {:#?}",
        summary.findings
    );
    assert_eq!(
        summary.cleanup_left,
        Some(0),
        "objects left after cleanup, or the prefix could not be listed"
    );
}

#[test]
fn fs_soak_dry_run_exercises_restarts_fresh_meta_and_restores() {
    let mut work = tempfile::tempdir().expect("tempdir");
    let replica = work.path().join("replica");
    fs::create_dir_all(&replica).expect("create replica dir");
    let summary_path = work.path().join("summary.json");
    let cfg = SoakConfig {
        duration: Duration::from_secs(6),
        check_every: Duration::from_secs(3),
        restart_every: Some(Duration::from_millis(1500)),
        fresh_meta_every: 2,
        go_verify: GoVerify::Auto,
        go_verify_every: 1,
        schedule: Schedule::FAST,
        seed: 0x50a6_7e57,
        summary_json: Some(summary_path.clone()),
        min_commits: 20,
    };
    let summary = run_soak(Target::Fs { root: replica }, cfg, &mut work);
    assert!(
        summary.findings.is_empty(),
        "findings: {:?}",
        summary.findings
    );
    assert_eq!(summary.cleanup_left, Some(0));
    assert!(
        summary.stats.commits >= 20,
        "commits: {}",
        summary.stats.commits
    );
    assert!(
        summary.stats.sigterm_restarts >= 1,
        "expected at least 1 SIGTERM restart"
    );
    assert!(
        summary.stats.sigkill_restarts >= 1,
        "expected at least 1 SIGKILL restart"
    );
    assert!(
        summary.stats.fresh_meta_restarts >= 1,
        "expected at least 1 fresh-meta-dir restart"
    );
    assert!(
        summary.stats.lsr_restores >= 2,
        "expected at least 2 lsr restores"
    );
    assert_eq!(
        summary.stats.lsr_restores,
        summary.stats.lsr_restores_passed
    );
    if summary.go_binary.is_some() {
        assert!(
            summary.stats.go_restores >= 1,
            "expected Go restores when pinned Go binary is present"
        );
        assert_eq!(summary.stats.go_restores, summary.stats.go_restores_passed);
    }
    let written: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&summary_path).expect("read summary"))
            .expect("valid summary json");
    assert_eq!(written["provider"], "fs");
    assert_eq!(written["cleanup_left"], 0);
}

/// The config of a soak a test drives by hand: compressed intervals, and no timed checkpoint, so
/// only the test moves the head.
fn by_hand(go_verify: GoVerify) -> SoakConfig {
    SoakConfig {
        duration: Duration::ZERO,
        check_every: Duration::ZERO,
        restart_every: None,
        fresh_meta_every: 0,
        go_verify,
        go_verify_every: 1,
        schedule: Schedule {
            checkpoint: Duration::from_secs(3600),
            ..Schedule::FAST
        },
        seed: 1,
        summary_json: None,
        min_commits: 0,
    }
}

/// A soak over a directory replica inside `work`.
fn fs_soak(work: &mut TempDir, go_verify: GoVerify) -> Soak<'_> {
    let root = work.path().join("replica");
    start(Target::Fs { root }, by_hand(go_verify), work)
}

/// A work directory inside one that is removed whatever a soak keeps.
fn nested_work() -> (TempDir, TempDir) {
    let outer = tempfile::tempdir().expect("tempdir");
    let work = tempfile::tempdir_in(outer.path()).expect("tempdir");
    (outer, work)
}

/// Commits what a timed checkpoint of the replicator's commits, and waits for it to reach the
/// store.
fn bump_seq(soak: &mut Soak<'_>) {
    let conn = rusqlite::Connection::open(&soak.db).expect("open");
    conn.execute(
        "INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET seq = seq + 1",
        [],
    )
    .expect("bump the sequence");
    drop(conn);
    soak.acknowledge();
}

/// Ends a soak as `end` does, asserts that what a reader of it needs is still there, and returns
/// whether `end` panicked.
fn kept_after(end: impl FnOnce(&mut Soak<'_>)) -> bool {
    let (_outer, mut work) = nested_work();
    let dir = work.path().to_path_buf();
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let mut soak = fs_soak(&mut work, GoVerify::Off);
        soak.commit(None);
        end(&mut soak);
    }))
    .is_err();
    drop(work);
    let store = Store::Fs(FsStore::new(dir.join("replica")));
    let head = newest_txid(&store, Duration::ZERO);
    assert!(head.is_some_and(|t| t > 0), "the replica is gone: {head:?}");
    assert!(dir.join("lsr.log").exists(), "the log is gone");
    panicked
}

/// Nothing is committed after `lsr` starts, so its one upload is the first transaction, which
/// goes to the snapshot level alone.
#[test]
fn a_replica_holding_only_its_first_snapshot_is_caught_up() {
    let mut work = tempfile::tempdir().expect("tempdir");
    let mut soak = fs_soak(&mut work, GoVerify::Off);
    soak.acknowledge();
    assert_eq!(soak.last, 1);
}

#[test]
fn a_soak_with_a_finding_keeps_its_replica_and_log() {
    assert!(!kept_after(
        |soak| soak.finding("planted by this test".to_owned())
    ));
}

#[test]
fn a_soak_that_panics_keeps_its_replica_and_log() {
    assert!(kept_after(|_| panic!("planted by this test")));
}

#[test]
fn a_listing_that_keeps_failing_is_skipped_and_the_soak_still_ends() {
    let mut work = tempfile::tempdir().expect("tempdir");
    let broken = FsStore::new(work.path().join("replica")).level_dir(Level::ALL[5]);
    let mut soak = fs_soak(&mut work, GoVerify::Off);
    soak.commit(None);
    // A level's directory replaced by a file: every listing of that level fails.
    fs::write(broken, "").expect("write");
    assert_eq!(soak.boundaries(), None);
    assert_eq!(newest_txid(&soak.store, Duration::ZERO), None);
    assert_eq!(soak.finish(), Ending::Cleaned(None));
}

#[test]
fn a_commit_of_the_replicator_s_during_the_restores_retakes_the_check() {
    let mut work = tempfile::tempdir().expect("tempdir");
    let mut soak = fs_soak(&mut work, GoVerify::Auto);
    soak.commit(Some(Step::Insert(5)));
    let go = soak.go_bin.clone();
    let mut bumps = 1;
    soak.check_latest(1, go.as_deref(), |soak| {
        if bumps > 0 {
            bumps -= 1;
            bump_seq(soak);
        }
    });
    assert!(soak.findings.is_empty(), "{:#?}", soak.findings);
    assert_eq!(soak.stats.retakes, 1);
    assert_eq!(soak.stats.lsr_restores, 1);
    assert_eq!(soak.stats.lsr_restores_passed, 1);
}

#[test]
fn a_head_that_never_holds_still_is_a_finding() {
    let (_outer, mut work) = nested_work();
    let mut soak = fs_soak(&mut work, GoVerify::Off);
    soak.commit(Some(Step::Insert(5)));
    soak.check_latest(1, None, bump_seq);
    assert_eq!(soak.stats.retakes, RETAKES);
    assert_eq!(soak.findings.len(), 1, "{:#?}", soak.findings);
    assert!(soak.findings[0].contains("never held still"));
}

/// `lsr` reading a config whose levels are due once a day compacts in the window it starts in
/// and then no more; a soak that expects them every few seconds says so.
#[test]
#[expect(clippy::disallowed_methods, reason = "a deadline on a real process")]
fn compaction_levels_that_stop_firing_are_a_finding() {
    let (_outer, mut work) = nested_work();
    let mut soak = fs_soak(&mut work, GoVerify::Off);
    let day = Duration::from_secs(86_400);
    let never = Schedule {
        levels: [day, day * 2, day * 3],
        snapshot: day * 4,
        retention: day * 4,
        ..soak.cfg.schedule
    };
    soak.target
        .write_config(&soak.config_path, &soak.db, &never);
    // `lsr` has to be up before it is signalled, or SIGTERM ends it with no handler installed.
    soak.commit(None);
    soak.restart();
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut check_num = 0;
    while soak.findings.is_empty() {
        assert!(
            Instant::now() < deadline,
            "no finding after {check_num} checks"
        );
        soak.commit(None);
        check_num += 1;
        soak.check(check_num);
    }
    assert!(
        soak.findings.iter().any(|f| f.starts_with("level 1 ")),
        "{:#?}",
        soak.findings
    );
}

/// `scripts/provider.sh` deletes the run prefix when its command ends, which would take a failed
/// soak's replica with it. It must keep it for the soak recipe, and the command the harness
/// prints must delete it. Both run here against a stand-in `aws`.
#[test]
fn the_provider_script_keeps_a_failed_soak_s_prefix_and_the_printed_command_deletes_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let calls = dir.path().join("aws.calls");
    let bin = dir.path().join("bin");
    fs::create_dir(&bin).expect("bin");
    let aws = bin.join("aws");
    let stand_in = format!("#!/bin/sh\necho \"$@\" >> '{}'\n", calls.display());
    fs::write(&aws, stand_in).expect("write aws");
    fs::set_permissions(&aws, fs::Permissions::from_mode(0o755)).expect("chmod");
    let env = dir.path().join("tigris.env");
    let settings = "AWS_ACCESS_KEY_ID=k\nAWS_SECRET_ACCESS_KEY=s\nAWS_REGION=auto\nAWS_ENDPOINT_URL_S3=http://127.0.0.1:9\n";
    fs::write(&env, settings).expect("write env");
    let run = |command: &str, keep: bool| {
        let mut shell = Command::new("bash");
        shell
            .args(["-c", command])
            .current_dir(workspace_root())
            .env_clear()
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .env("HOME", dir.path())
            .env("LSR_PROVIDER_ENV", &env);
        if keep {
            shell.env("LSR_PROVIDER_KEEP_ON_FAILURE", "1");
        }
        let passed = shell.status().expect("run the script").success();
        let made = fs::read_to_string(&calls).unwrap_or_default();
        if !made.is_empty() {
            fs::remove_file(&calls).expect("reset the calls");
        }
        (passed, made)
    };

    let (passed, made) = run("./scripts/provider.sh tigris false", true);
    assert!(!passed && made.is_empty(), "the prefix was touched: {made}");
    for (command, keep) in [
        ("./scripts/provider.sh tigris false", false),
        ("./scripts/provider.sh tigris true", true),
    ] {
        let (_, made) = run(command, keep);
        assert!(made.contains(" s3 rm "), "{command}, keep {keep}: {made}");
    }

    let kept = Target::Cloud(CloudBucket {
        provider: CloudProvider::Tigris,
        endpoint: String::new(),
        region: String::new(),
        bucket: String::new(),
        path: "provider-runs/tigris/kept/soak".into(),
        access: String::new(),
        secret: String::new(),
    });
    let (passed, made) = run(&kept.delete_command(), false);
    assert!(passed, "{made}");
    assert_eq!(
        made.lines().next(),
        Some(
            "s3 rm --recursive s3://litestream-rs-test/provider-runs/tigris/kept/soak/ --endpoint-url http://127.0.0.1:9"
        )
    );
}

/// nextest gives a test the first override that names it, and the `soak::` one for the simulator
/// kills a run after 30 minutes: this harness's own must name it, and stand first.
#[test]
fn the_provider_soak_has_its_own_time_limit() {
    let config = include_str!("../../../../.config/nextest.toml");
    let own = config.find("test(=soak::lsr_replicate_soaks_against_provider)");
    let shared = config.find("|soak|");
    assert!(own.is_some() && shared.is_some(), "{own:?} {shared:?}");
    assert!(own < shared, "the 30-minute limit comes first");
}

#[test]
fn provider_configs_render_expected_s3_and_fs_settings() {
    let db = Path::new("/tmp/app.db");
    let aws = Target::Cloud(CloudBucket {
        provider: CloudProvider::Aws,
        endpoint: "https://s3.us-west-2.amazonaws.com".into(),
        region: "us-west-2".into(),
        bucket: "my-aws-bucket".into(),
        path: "prefix/soak".into(),
        access: "k".into(),
        secret: "s".into(),
    });
    let aws_yaml = aws.render_config(db, &Schedule::PRODUCTION);
    assert!(aws_yaml.contains("region: us-west-2"));
    assert!(!aws_yaml.contains("endpoint:"));
    assert!(!aws_yaml.contains("force-path-style:"));

    let tigris = Target::Cloud(CloudBucket {
        provider: CloudProvider::Tigris,
        endpoint: "https://fly.storage.tigris.dev".into(),
        region: "auto".into(),
        bucket: "my-tigris-bucket".into(),
        path: "prefix/soak".into(),
        access: "k".into(),
        secret: "s".into(),
    });
    let tigris_yaml = tigris.render_config(db, &Schedule::PRODUCTION);
    assert!(tigris_yaml.contains("endpoint: https://fly.storage.tigris.dev"));
    assert!(tigris_yaml.contains("force-path-style: false"));

    let r2 = Target::Cloud(CloudBucket {
        provider: CloudProvider::R2,
        endpoint: "https://acct.r2.cloudflarestorage.com".into(),
        region: "auto".into(),
        bucket: "my-r2-bucket".into(),
        path: "prefix/soak".into(),
        access: "k".into(),
        secret: "s".into(),
    });
    let r2_yaml = r2.render_config(db, &Schedule::PRODUCTION);
    assert!(r2_yaml.contains("endpoint: https://acct.r2.cloudflarestorage.com"));
    assert!(r2_yaml.contains("force-path-style: true"));

    let fs_target = Target::Fs {
        root: PathBuf::from("/tmp/replica"),
    };
    let fs_yaml = fs_target.render_config(db, &Schedule::FAST);
    assert!(fs_yaml.contains("type: file"));
    assert!(fs_yaml.contains("path: /tmp/replica"));
    assert!(fs_yaml.contains("sync-interval: 100ms"));
}
