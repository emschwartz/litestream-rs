//! Multi-provider soak harness for `lsr replicate` (`just soak-provider <tigris|aws|r2> <hours>`,
//! `just soak-s3`, `just soak-r2`, `just soak-tigris`, `just soak-fs`).
//!
//! A synthetic SQLite writer (the compat workload: inserts, updates, deletes, overflow blobs, a
//! scratch table filled, dropped and VACUUMed, and outside TRUNCATE checkpoints) commits beside
//! `lsr replicate -config`. After each commit the harness waits until the newest level-0 object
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
//!   `litestream restore`, checking page-hash equality and `PRAGMA integrity_check`.
//!
//! Findings are collected and asserted only after `lsr` stops, the run prefix is cleaned up, and
//! the structured JSON summary (`SUMMARY {...}`) is emitted.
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
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use lsr_compat::{
    GoVersion, PageDigest, SplitMix, Step, Workload, go_binary, hash_pages, integrity_check,
};
use lsr_core::needs::{RealBucket, real_bucket};
use lsr_core::{FileInfo, Level, ObjectStore, PageLimit, ReadLen};
use lsr_ltx::{HEADER_LEN, Header};
use lsr_store_fs::FsStore;
use lsr_store_s3::{ReqwestTransport, S3Credentials, S3Store, SecretString};
use serde_json::json;

/// Runs `future` over a runtime of its own, as `lsr` runs its commands.
fn block_on<F: std::future::Future + Send>(future: F) -> F::Output
where
    F::Output: Send,
{
    lsr_replica::block_on(future).expect("a runtime")
}

/// The longest one commit may take to reach the store before the soak gives up.
const CATCH_UP: Duration = Duration::from_secs(600);
/// The snapshot retention in production config; a sampled target is picked an hour inside it.
const RETENTION_HOURS: u64 = 6;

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
    fast_intervals: bool,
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
        let fast_intervals = env_bool("LSR_SOAK_FAST_INTERVALS", false);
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
            fast_intervals,
            seed,
            summary_json,
            min_commits,
        }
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

    fn render_config(&self, db: &Path, fast_intervals: bool) -> String {
        let (levels, snap_interval, l0_ret, l0_check, monitor, checkpoint, sync) = if fast_intervals
        {
            (
                "  - interval: 1s\n  - interval: 3s\n  - interval: 10s",
                "15s",
                "10s",
                "2s",
                "100ms",
                "5s",
                "100ms",
            )
        } else {
            (
                "  - interval: 30s\n  - interval: 5m\n  - interval: 30m",
                "1h",
                "5m",
                "30s",
                "1s",
                "1m",
                "1s",
            )
        };
        let replica = match self {
            Self::Cloud(b) => b.replica_yaml(sync),
            Self::Fs { root } => format!(
                "      type: file
      path: {root}
      sync-interval: {sync}",
                root = root.display(),
            ),
        };
        format!(
            "levels:
{levels}
snapshot:
  interval: {snap_interval}
  retention: {RETENTION_HOURS}h
l0-retention: {l0_ret}
l0-retention-check-interval: {l0_check}
dbs:
  - path: {db}
    monitor-interval: {monitor}
    checkpoint-interval: {checkpoint}
    replica:
{replica}
",
            db = db.display(),
        )
    }

    fn write_config(&self, config: &Path, db: &Path, fast_intervals: bool) {
        let text = self.render_config(db, fast_intervals);
        fs::write(config, text).expect("write the config");
    }

    fn apply_env(&self, cmd: &mut Command) {
        match self {
            Self::Cloud(b) => b.apply_env(cmd),
            Self::Fs { .. } => {}
        }
    }

    /// Runs `lsr restore -config <config> -o <out> [-txid <hex>] <db>`.
    fn restore_lsr(
        &self,
        config: &Path,
        db: &Path,
        out: &Path,
        txid: Option<u64>,
    ) -> (i32, String) {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_lsr"));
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
        let run = cmd.output().expect("run lsr restore");
        let code = run.status.code().unwrap_or(-1);
        (code, String::from_utf8_lossy(&run.stderr).into_owned())
    }

    /// Runs Go `litestream restore -config <config> -o <out> [-txid <hex>] <db>`.
    fn restore_go(
        &self,
        go_bin: &Path,
        config: &Path,
        db: &Path,
        out: &Path,
        txid: Option<u64>,
    ) -> (i32, String) {
        let mut cmd = Command::new(go_bin);
        cmd.arg("restore")
            .arg("-config")
            .arg(config)
            .arg("-o")
            .arg(out);
        if let Some(txid) = txid {
            cmd.args(["-txid", &format!("{txid:016x}")]);
        }
        cmd.arg(db);
        // Go's AWS SDK refuses AWS_CA_BUNDLE with litestream's HTTP client.
        cmd.env_remove("AWS_CA_BUNDLE");
        self.apply_env(&mut cmd);
        let run = cmd.output().expect("run go litestream restore");
        let code = run.status.code().unwrap_or(-1);
        (code, String::from_utf8_lossy(&run.stderr).into_owned())
    }
}

enum Store {
    S3(S3Store<ReqwestTransport>),
    Fs(FsStore),
}

impl Store {
    fn list(&self, level: Level, after: Option<lsr_ltx::TxidRange>) -> lsr_core::Listing {
        match self {
            Self::S3(s) => block_on(s.list(level, after, PageLimit::MAX)).expect("list"),
            Self::Fs(s) => block_on(s.list(level, after, PageLimit::MAX)).expect("list"),
        }
    }

    fn try_list(
        &self,
        level: Level,
        after: Option<lsr_ltx::TxidRange>,
    ) -> Option<lsr_core::Listing> {
        match self {
            Self::S3(s) => block_on(s.list(level, after, PageLimit::MAX)).ok(),
            Self::Fs(s) => block_on(s.list(level, after, PageLimit::MAX)).ok(),
        }
    }

    fn try_read(&self, key: &lsr_core::FileKey, offset: u64, len: ReadLen) -> Option<Vec<u8>> {
        match self {
            Self::S3(s) => block_on(s.read(key, offset, len)).ok(),
            Self::Fs(s) => block_on(s.read(key, offset, len)).ok(),
        }
    }

    fn delete(&self, keys: &[lsr_core::FileKey]) {
        match self {
            Self::S3(s) => block_on(s.delete(keys)).expect("delete"),
            Self::Fs(s) => block_on(s.delete(keys)).expect("delete"),
        }
    }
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

fn newest_l0(store: &Store) -> Option<FileInfo> {
    let mut newest: Option<FileInfo> = None;
    let mut after = None;
    loop {
        let page = store.try_list(Level::ZERO, after)?;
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

/// The transaction the store reached when its newest level-0 object ends at the live WAL's
/// committed end, in the same WAL generation; `None` while it has not.
fn caught_up(store: &Store, wl: &Workload, db: &Path) -> Option<u64> {
    let newest = newest_l0(store)?;
    let len = ReadLen::new(u32::try_from(HEADER_LEN).ok()?)?;
    let bytes = store.try_read(&newest.key, 0, len)?;
    if bytes.len() < HEADER_LEN {
        return None;
    }
    let header = Header::decode(bytes[..HEADER_LEN].try_into().unwrap()).ok()?;
    let mut head = [0u8; 32];
    fs::File::open(db.with_extension("db-wal"))
        .and_then(|mut f| f.read_exact(&mut head))
        .ok()?;
    let salts = (
        u32::from_be_bytes(head[16..20].try_into().unwrap()),
        u32::from_be_bytes(head[20..24].try_into().unwrap()),
    );
    let frame = u64::from(wl.page_size()) + 24;
    let end = wl.wal_frames().ok()? * frame + 32;
    let wal = header.fields().wal?;
    (wal.salts() == salts && wal.offset() + wal.size() == end)
        .then(|| newest.key.range().max().get())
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

/// The live WAL's salts and committed frame count: a replicator commit changes them.
fn wal_mark(wl: &Workload, db: &Path) -> Option<((u32, u32), u64)> {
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

/// Resident memory (KiB), threads and open files of one process, from ps and lsof.
fn resources(pid: u32) -> String {
    let pid = pid.to_string();
    let run = |cmd: &str, args: &[&str]| {
        Command::new(cmd)
            .args(args)
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
            .unwrap_or_default()
    };
    let rss = run("ps", &["-o", "rss=", "-p", &pid]);
    let threads = if Path::new("/proc").exists() {
        run("sh", &["-c", &format!("ls /proc/{pid}/task | wc -l")])
    } else {
        run(
            "sh",
            &["-c", &format!("ps -M -p {pid} | tail -n +2 | wc -l")],
        )
    };
    let files = run(
        "sh",
        &[
            "-c",
            &format!("lsof -p {pid} 2>/dev/null | tail -n +2 | wc -l"),
        ],
    );
    format!(
        "rss_kib {} threads {} files {}",
        rss.trim(),
        threads.trim(),
        files.trim()
    )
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
    cleanup_left: usize,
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
            },
            "lag_ms": {
                "samples": self.stats.lag_samples,
                "max": self.stats.lag_max_ms,
                "mean": self.stats.mean_lag_ms(),
            },
            "log_warnings": self.log_warnings,
            "cleanup_left": self.cleanup_left,
            "findings": self.findings,
        })
    }
}

struct Soak {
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
    last: u64,
    /// Every acknowledged transaction inside the retention window, by TXID.
    acked: BTreeMap<u64, Acked>,
    findings: Vec<String>,
    /// Warning lines of the log already printed.
    warned: usize,
    cleaned: Option<usize>,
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

impl Soak {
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

    /// Waits until the store holds everything the WAL has committed and records the
    /// transaction it reached.
    #[expect(
        clippy::disallowed_methods,
        reason = "a commit's catch-up has a deadline and lag measurement"
    )]
    fn acknowledge(&mut self) {
        let started = Instant::now();
        let deadline = started + CATCH_UP;
        let poll = self.target.poll_interval();
        self.last = loop {
            if let Some(txid) = caught_up(&self.store, &self.wl, &self.db) {
                self.stats.record_lag(started.elapsed());
                break txid;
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
        };
    }

    /// Acknowledges the head and records its pages. Retakes the copy if a replicator commit
    /// moved the WAL during the read transaction.
    #[expect(
        clippy::disallowed_methods,
        reason = "an entry's age bounds the window"
    )]
    fn record(&mut self) {
        loop {
            self.acknowledge();
            let before = wal_mark(&self.wl, &self.db);
            let pages = live_pages(&self.db, &self.scratch);
            if before.is_some() && wal_mark(&self.wl, &self.db) == before {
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
            self.findings.push(format!(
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

    /// Restores at `txid` (Latest when `None`) with `lsr restore` and compares with `want`.
    #[expect(
        clippy::disallowed_methods,
        reason = "the soak measures real restore time"
    )]
    fn compare_lsr(&mut self, label: &str, txid: Option<u64>, want: (u64, u32)) -> Duration {
        let out = self.scratch.join("restored-lsr.db");
        remove(&out);
        let started = Instant::now();
        let (code, stderr) = self
            .target
            .restore_lsr(&self.config_path, &self.db, &out, txid);
        let took = started.elapsed();
        self.stats.lsr_restores += 1;
        let got = (code == 0)
            .then(|| hash_pages(&out).ok())
            .flatten()
            .filter(|_| integrity_check(&out).is_ok());
        match got {
            Some(got) if digest(&got) == want.0 => {
                self.stats.lsr_restores_passed += 1;
                eprintln!(
                    "CHECK {label} (lsr): same pages ({} pages) in {:.2} s",
                    got.page_count,
                    took.as_secs_f64()
                );
            }
            Some(got) => self.findings.push(format!(
                "{label} (lsr): {} pages restored, {} expected, pages differ",
                got.page_count, want.1
            )),
            None => self.findings.push(format!(
                "{label} (lsr): restore exit {code}: {}",
                stderr.trim()
            )),
        }
        remove(&out);
        took
    }

    /// Restores at `txid` with Go `litestream restore` and compares with `want`.
    #[expect(
        clippy::disallowed_methods,
        reason = "the soak measures real restore time"
    )]
    fn compare_go(
        &mut self,
        go_bin: &Path,
        label: &str,
        txid: Option<u64>,
        want: (u64, u32),
    ) -> Duration {
        let out = self.scratch.join("restored-go.db");
        remove(&out);
        let started = Instant::now();
        let (code, stderr) =
            self.target
                .restore_go(go_bin, &self.config_path, &self.db, &out, txid);
        let took = started.elapsed();
        self.stats.go_restores += 1;
        let got = (code == 0)
            .then(|| hash_pages(&out).ok())
            .flatten()
            .filter(|_| integrity_check(&out).is_ok());
        match got {
            Some(got) if digest(&got) == want.0 => {
                self.stats.go_restores_passed += 1;
                eprintln!(
                    "CHECK {label} (go): same pages ({} pages) in {:.2} s",
                    got.page_count,
                    took.as_secs_f64()
                );
            }
            Some(got) => self.findings.push(format!(
                "{label} (go): {} pages restored, {} expected, pages differ",
                got.page_count, want.1
            )),
            None => self.findings.push(format!(
                "{label} (go): restore exit {code}: {}",
                stderr.trim()
            )),
        }
        remove(&out);
        took
    }

    /// TXIDs a replica promises to restore exactly: the ends of files on compacted levels
    /// and snapshots, as listed now.
    fn boundaries(&self) -> Vec<u64> {
        let mut ends = Vec::new();
        for level in Level::ALL.into_iter().filter(|&l| l != Level::ZERO) {
            let mut after = None;
            loop {
                let page = self.store.list(level, after);
                ends.extend(page.files.iter().map(|f| f.key.range().max().get()));
                match page.next {
                    Some(next) => after = Some(next),
                    None => break,
                }
            }
        }
        ends
    }

    fn check(&mut self, check_num: u64) {
        self.record();
        let latest = self
            .acked
            .get(&self.last)
            .map(|a| (a.digest, a.pages))
            .expect("the head");
        let latest_label = format!("check {check_num} latest {:x}", self.last);
        let latest_took = self.compare_lsr(&latest_label, None, latest);
        let run_go = self
            .go_bin
            .clone()
            .filter(|_| check_num.is_multiple_of(self.cfg.go_verify_every));
        if let Some(ref go_bin) = run_go {
            let _ = self.compare_go(go_bin, &latest_label, None, latest);
        }
        let window = Duration::from_secs((RETENTION_HOURS - 1) * 3600);
        self.acked.retain(|_, a| a.at.elapsed() < window);
        let pool: Vec<u64> = self
            .boundaries()
            .into_iter()
            .filter(|t| self.acked.contains_key(t) && *t != self.last)
            .collect();
        let mut target_took = None;
        if let Some(len) = u64::try_from(pool.len()).ok().filter(|&n| n > 0) {
            let txid = pool[usize::try_from(self.rng.below(len)).unwrap()];
            let want = self
                .acked
                .get(&txid)
                .map(|a| (a.digest, a.pages))
                .expect("acked");
            let label = format!("check {check_num} txid {txid:x} of {len}");
            target_took = Some(self.compare_lsr(&label, Some(txid), want));
            if let Some(ref go_bin) = run_go {
                let _ = self.compare_go(go_bin, &label, Some(txid), want);
            }
        } else {
            eprintln!("CHECK {check_num}: no compacted boundary acknowledged yet");
        }
        let log = fs::read_to_string(&self.log).unwrap_or_default();
        let warned: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("WARN") || l.contains("ERROR") || l.contains("degraded"))
            .collect();
        let warnings = warned.len();
        for line in warned.iter().skip(self.warned).take(20) {
            eprintln!("LSR {line}");
        }
        self.warned = warnings;
        eprintln!(
            "CHECK {check_num}: commits {} restarts {} head {:x} acked {} | restore latest {:.2} s target {} | lsr {} | log warnings {warnings} | findings {}",
            self.stats.commits,
            self.stats.restarts,
            self.last,
            self.acked.len(),
            latest_took.as_secs_f64(),
            target_took.map_or_else(
                || "none".to_owned(),
                |t| format!("{:.2} s", t.as_secs_f64())
            ),
            resources(self.child.id()),
            self.findings.len()
        );
    }

    /// Stops `lsr`, deletes the run prefix, and returns the count of objects left behind.
    fn stop_and_cleanup(&mut self) -> usize {
        if let Some(left) = self.cleaned {
            return left;
        }
        if matches!(self.child.try_wait(), Ok(None)) {
            let sent = Command::new("kill")
                .args(["-INT", &self.child.id().to_string()])
                .status();
            if sent.is_err() {
                drop(self.child.kill());
            }
        }
        let status = self.child.wait().expect("wait for lsr");
        eprintln!("STOP lsr replicate: {status}; {}", tail(&self.log));
        let left = delete_all(&self.store);
        eprintln!(
            "CLEANUP {left} objects left under {}",
            self.target.display_prefix()
        );
        self.cleaned = Some(left);
        left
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

/// Stops the replicator and deletes the run prefix when the soak ends, passed or not, so
/// a panic leaves neither a process nor objects behind.
impl Drop for Soak {
    fn drop(&mut self) {
        let left = self.stop_and_cleanup();
        assert!(std::thread::panicking() || left == 0, "{left} objects left");
    }
}

fn tail(log: &Path) -> String {
    let text = fs::read_to_string(log).unwrap_or_default();
    let lines: Vec<&str> = text.lines().rev().take(10).collect();
    lines.into_iter().rev().collect::<Vec<_>>().join(" | ")
}

/// Deletes every object under the replica's prefix; returns how many are left.
fn delete_all(store: &Store) -> usize {
    for level in Level::ALL {
        let mut after = None;
        loop {
            let page = store.list(level, after);
            let keys: Vec<_> = page.files.iter().map(|f| f.key).collect();
            for chunk in keys.chunks(500) {
                store.delete(chunk);
            }
            match page.next {
                Some(next) => after = Some(next),
                None => break,
            }
        }
    }
    Level::ALL
        .iter()
        .map(|&l| {
            let page = store.list(l, None);
            page.files.len() + page.skipped
        })
        .sum()
}

fn start(target: Target, cfg: SoakConfig, work: &Path) -> Soak {
    let db = work.join("app.db");
    let config_path = work.join("litestream.yml");
    let meta_dir = work.join(".app.db-litestream");
    target.write_config(&config_path, &db, cfg.fast_intervals);
    let wl = Workload::create(&db, 4096, 0x50_a6).expect("workload");
    let log = work.join("lsr.log");
    let go_bin = resolve_go_binary(cfg.go_verify);
    let child = spawn_lsr(&target, &config_path, &log);
    let store = target.store();
    let scratch = work.join("scratch");
    fs::create_dir_all(&scratch).expect("scratch");
    let seed = cfg.seed;
    Soak {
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
        last: 0,
        acked: BTreeMap::new(),
        findings: Vec::new(),
        warned: 0,
        cleaned: None,
    }
}

/// Runs the full soak loop and returns its structured summary after stopping and cleaning up.
#[expect(
    clippy::disallowed_methods,
    reason = "a soak runs for a wall-clock length"
)]
fn run_soak(target: Target, cfg: SoakConfig, work: &Path) -> Summary {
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
    let began = Instant::now();
    let mut next_check = began + soak.cfg.check_every;
    let mut next_restart = soak.cfg.restart_every.map(|d| began + d);
    let mut check_num = 0u64;
    let mut i = 0u64;
    while began.elapsed() < soak.cfg.duration || soak.stats.commits < soak.cfg.min_commits {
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
    let elapsed_secs = began.elapsed().as_secs_f64();
    let cleanup_left = soak.stop_and_cleanup();
    let summary = Summary {
        provider: soak.target.provider(),
        prefix: soak.target.display_prefix(),
        elapsed_secs,
        head_txid: soak.last,
        stats: std::mem::take(&mut soak.stats),
        go_binary: soak.go_bin.as_ref().map(|p| p.display().to_string()),
        log_warnings: soak.warned,
        cleanup_left,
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
    let work = tempfile::tempdir().expect("tempdir");
    let target = Target::from_env(work.path());
    let summary = run_soak(target, cfg, work.path());
    assert_eq!(summary.cleanup_left, 0, "objects left after cleanup");
    assert!(
        summary.findings.is_empty(),
        "findings: {:#?}",
        summary.findings
    );
}

#[test]
fn fs_soak_dry_run_exercises_restarts_fresh_meta_and_restores() {
    let work = tempfile::tempdir().expect("tempdir");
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
        fast_intervals: true,
        seed: 0x50a6_7e57,
        summary_json: Some(summary_path.clone()),
        min_commits: 20,
    };
    let summary = run_soak(Target::Fs { root: replica }, cfg, work.path());
    assert!(
        summary.findings.is_empty(),
        "findings: {:?}",
        summary.findings
    );
    assert_eq!(summary.cleanup_left, 0);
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
    let aws_yaml = aws.render_config(db, false);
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
    let tigris_yaml = tigris.render_config(db, false);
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
    let r2_yaml = r2.render_config(db, false);
    assert!(r2_yaml.contains("endpoint: https://acct.r2.cloudflarestorage.com"));
    assert!(r2_yaml.contains("force-path-style: true"));

    let fs_target = Target::Fs {
        root: PathBuf::from("/tmp/replica"),
    };
    let fs_yaml = fs_target.render_config(db, true);
    assert!(fs_yaml.contains("type: file"));
    assert!(fs_yaml.contains("path: /tmp/replica"));
    assert!(fs_yaml.contains("sync-interval: 100ms"));
}
