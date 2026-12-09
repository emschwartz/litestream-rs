//! A running replicator process, Go's `litestream replicate` or Rust's `lsr replicate`, and
//! the one way the harness waits: polling a condition.
//!
//! Both kinds write their output to one log file. A test knows a process is up when its log
//! says so ([`Replicator::wait_up`]): both log Go's [`UP_LINE`], Go once its store runs and
//! `lsr` once a database's read transaction is held; [`Replicator::wait_up_all`] waits for
//! one line per database. Both programs run from a config file ([`Replicator::start`],
//! [`Replicator::start_lsr_config`]), or Rust from Go's two-argument form
//! ([`Replicator::start_lsr`], `lsr replicate DB_PATH file://REPLICA`). [`Replicator::stop`] is the
//! operator's SIGINT, after which both drain and exit; [`Replicator::kill`] is SIGKILL, the
//! crash the alternation test ends each turn with.
//!
//! [`lsr_binary`] builds `lsr` with cargo before a test runs it: a test of one crate cannot
//! name another crate's binary, and building every time keeps a stale binary out of the run
//! (cargo returns at once when nothing changed). It returns a hard link to the build
//! (`pin`), so a rebuild while a test runs never changes or removes the binary under it.

use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::binaries::workspace_root;
use crate::error::CompatError;
use crate::s3::{home_beside, scrub_env};

const POLL: Duration = Duration::from_millis(20);

/// What Go's `litestream replicate` and `lsr replicate` both log once a database replicates.
pub const UP_LINE: &str = "replicating to";

/// Polls `cond` until it holds or `timeout` passes.
///
/// # Errors
/// [`CompatError::Timeout`] naming `what`, or whatever `cond` returned.
#[expect(
    clippy::disallowed_methods,
    reason = "waits on a real Go process, which keeps real time"
)]
pub fn wait_until(
    what: &str,
    timeout: Duration,
    mut cond: impl FnMut() -> Result<bool, CompatError>,
) -> Result<(), CompatError> {
    let deadline = Instant::now().checked_add(timeout);
    loop {
        if cond()? {
            return Ok(());
        }
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(CompatError::Timeout(what.to_owned()));
        }
        std::thread::sleep(POLL);
    }
}

/// How many log lines [`Replicator::explain`] adds to a timeout.
pub const TIMEOUT_LOG_LINES: usize = 40;

/// Which program a [`Replicator`] runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Go's `litestream replicate -config <file>`.
    Go,
    /// Rust's `lsr replicate <db> <replica url>` or `lsr replicate -config <file>`.
    Rust,
}

impl Kind {
    /// The command, for messages.
    pub const fn command(self) -> &'static str {
        match self {
            Self::Go => "litestream replicate",
            Self::Rust => "lsr replicate",
        }
    }
}

/// A running replicator process, killed if dropped.
#[derive(Debug)]
pub struct Replicator {
    child: Child,
    log: PathBuf,
    kind: Kind,
}

fn lsr_path() -> PathBuf {
    let target = std::env::var_os("CARGO_TARGET_DIR").map_or_else(
        || workspace_root().join("target"),
        |dir| workspace_root().join(PathBuf::from(dir)),
    );
    target.join("debug").join("lsr")
}

/// Builds the `lsr` binary of this workspace (a debug build, `--locked`) and returns its path.
///
/// # Errors
/// [`CompatError::Process`] when cargo fails, [`CompatError::MissingBinary`] when the build
/// left no binary where it should be.
pub fn lsr_binary() -> Result<PathBuf, CompatError> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"));
    let output = Command::new(&cargo)
        .args(["build", "--locked", "-p", "lsr-cli", "--bin", "lsr"])
        .current_dir(workspace_root())
        .output()
        .map_err(CompatError::io("cargo"))?;
    if !output.status.success() {
        return Err(CompatError::Process {
            command: "cargo build -p lsr-cli --bin lsr".to_owned(),
            detail: String::from_utf8_lossy(&output.stderr).into_owned(),
        });
    }
    let path = lsr_path();
    if path.is_file() {
        pin(&path)
    } else {
        Err(CompatError::MissingBinary { path })
    }
}

/// A path to the build now at `built` that no later build changes: a hard link to it in
/// `lsr-pinned/` beside it, named by its inode, so every test of one build shares one.
///
/// Cargo replaces `target/debug/lsr` with a new file on every build, removing the old one
/// first. A test that ran it by that path for minutes while another process built again (an
/// edit in the same worktree, another test's `lsr_binary`) found it missing at a spawn, or ran
/// a different build halfway through a differential. The link keeps this build's file whole
/// whatever cargo does to the original. Each build a compat test ran stays here (24 MB for a
/// debug build) until `cargo clean`.
///
/// # Errors
/// [`CompatError::Io`] when the directory or the link cannot be made.
fn pin(built: &Path) -> Result<PathBuf, CompatError> {
    let dir = built.with_file_name("lsr-pinned");
    fs::create_dir_all(&dir).map_err(CompatError::io(&dir))?;
    // Link under a name of this process's first, then read the inode from that link: the
    // original may be replaced between any two calls, and the link is what holds the file.
    let fresh = dir.join(format!("new-{}", std::process::id()));
    drop(fs::remove_file(&fresh));
    fs::hard_link(built, &fresh).map_err(CompatError::io(&fresh))?;
    let inode = fs::metadata(&fresh).map_err(CompatError::io(&fresh))?.ino();
    let pinned = dir.join(format!("lsr-{inode}"));
    // A link of that name already holds this very file, since it keeps the inode alive: the
    // rename then leaves both names, and the fresh one goes.
    fs::rename(&fresh, &pinned).map_err(CompatError::io(&pinned))?;
    drop(fs::remove_file(&fresh));
    Ok(pinned)
}

/// Starts `command` with its output in `log`, never with the machine's own `AWS_*` or
/// `LITESTREAM_*` variables or home directory ([`crate::scrub_env`]): a replicator writing to
/// MinIO must not find a real key or endpoint.
fn spawn(command: &mut Command, binary: &Path, log: &Path) -> Result<Child, CompatError> {
    scrub_env(command, &home_beside(log))?;
    let out = fs::File::create(log).map_err(CompatError::io(log))?;
    let err = out.try_clone().map_err(CompatError::io(log))?;
    command
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .spawn()
        .map_err(CompatError::io(binary))
}

impl Replicator {
    /// Starts Go's `binary replicate -config config`, output to `log`.
    ///
    /// # Errors
    /// [`CompatError`] when the log or the process cannot be created.
    pub fn start(binary: &Path, config: &Path, log: &Path) -> Result<Self, CompatError> {
        let mut command = Command::new(binary);
        command.arg("replicate").arg("-config").arg(config);
        Ok(Self {
            child: spawn(&mut command, binary, log)?,
            log: log.to_path_buf(),
            kind: Kind::Go,
        })
    }

    /// Starts Rust's `binary replicate db file://replica` (from [`lsr_binary`]), Go's
    /// two-argument form, output to `log`. It stages in Go's meta directory beside the
    /// database, as Go does.
    ///
    /// # Errors
    /// [`CompatError`] when the log or the process cannot be created.
    pub fn start_lsr(
        binary: &Path,
        db: &Path,
        replica: &Path,
        log: &Path,
    ) -> Result<Self, CompatError> {
        let mut command = Command::new(binary);
        let url = format!("file://{}", replica.display());
        command.arg("replicate").arg(db).arg(url);
        Ok(Self {
            child: spawn(&mut command, binary, log)?,
            log: log.to_path_buf(),
            kind: Kind::Rust,
        })
    }

    /// Starts Rust's daemon, `binary replicate -config config` (from [`lsr_binary`]), output
    /// to `log`: the same command line Go's [`Replicator::start`] runs.
    ///
    /// # Errors
    /// [`CompatError`] when the log or the process cannot be created.
    pub fn start_lsr_config(binary: &Path, config: &Path, log: &Path) -> Result<Self, CompatError> {
        let mut command = Command::new(binary);
        command.arg("replicate").arg("-config").arg(config);
        Ok(Self {
            child: spawn(&mut command, binary, log)?,
            log: log.to_path_buf(),
            kind: Kind::Rust,
        })
    }

    /// The process's whole output so far.
    pub fn log_text(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Which program runs.
    pub const fn kind(&self) -> Kind {
        self.kind
    }

    /// The process id, for a test that pauses the process (SIGSTOP) at a point it observed,
    /// so the process cannot move past it before the kill.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// The last lines of the process output.
    pub fn log_tail(&self) -> String {
        let text = fs::read_to_string(&self.log).unwrap_or_default();
        let lines: Vec<&str> = text.lines().rev().take(8).collect();
        lines.into_iter().rev().collect::<Vec<_>>().join(" | ")
    }

    /// `err` with this process's last [`TIMEOUT_LOG_LINES`] log lines added when it is a
    /// timeout: a wait that runs out while the process still runs is a stall or a slow machine,
    /// and only the process's own log tells the two apart.
    #[must_use]
    pub fn explain(&self, err: CompatError) -> CompatError {
        match err {
            CompatError::Timeout(what) => {
                let text = fs::read_to_string(&self.log).unwrap_or_default();
                let lines: Vec<&str> = text.lines().collect();
                let from = lines.len().saturating_sub(TIMEOUT_LOG_LINES);
                let tail = lines.get(from..).unwrap_or_default().join("\n    ");
                CompatError::Timeout(format!(
                    "{what}; the {} log ends:\n    {tail}",
                    self.kind.command()
                ))
            }
            other @ (CompatError::Io { .. }
            | CompatError::Sqlite(_)
            | CompatError::Open(_)
            | CompatError::Json { .. }
            | CompatError::BadKey(_)
            | CompatError::MissingBinary { .. }
            | CompatError::Process { .. }
            | CompatError::Fixture(_)
            | CompatError::Integrity { .. }
            | CompatError::NotPages { .. }) => other,
        }
    }

    /// Fails with the log tail when the process has exited.
    ///
    /// # Errors
    /// [`CompatError::Process`] when it exited.
    pub fn ensure_running(&mut self) -> Result<(), CompatError> {
        match self.child.try_wait().map_err(CompatError::io(&self.log))? {
            None => Ok(()),
            Some(status) => Err(CompatError::Process {
                command: self.kind.command().to_owned(),
                detail: format!("exited early with {status}: {}", self.log_tail()),
            }),
        }
    }

    /// Waits until the log says the process runs.
    ///
    /// # Errors
    /// [`CompatError::Process`] when it exited first, [`CompatError::Timeout`] when it said
    /// nothing within `timeout`.
    pub fn wait_up(&mut self, timeout: Duration) -> Result<(), CompatError> {
        let log = self.log.clone();
        wait_until(&format!("{} to run", self.kind.command()), timeout, || {
            self.ensure_running()?;
            Ok(fs::read_to_string(&log).is_ok_and(|text| text.contains(UP_LINE)))
        })
    }

    /// Waits until the log says the process runs `databases` databases: one up line each.
    ///
    /// # Errors
    /// As [`Replicator::wait_up`].
    pub fn wait_up_all(&mut self, databases: usize, timeout: Duration) -> Result<(), CompatError> {
        let log = self.log.clone();
        let what = format!("{} to run {databases} databases", self.kind.command());
        wait_until(&what, timeout, || {
            self.ensure_running()?;
            let text = fs::read_to_string(&log).unwrap_or_default();
            Ok(text.lines().filter(|l| l.contains(UP_LINE)).count() >= databases)
        })
    }

    /// SIGKILL, then reap the process: a crash at whatever it was doing.
    ///
    /// # Errors
    /// [`CompatError::Process`] when it had already exited, since the kill would then
    /// prove nothing.
    pub fn kill(mut self) -> Result<(), CompatError> {
        self.ensure_running()?;
        self.child.kill().map_err(CompatError::io(&self.log))?;
        self.child.wait().map_err(CompatError::io(&self.log))?;
        Ok(())
    }

    /// SIGINT, the way an operator stops it, then wait for it to exit. Both kinds drain
    /// first. Fails when it does not stop, and for Rust when it exits non-zero: `lsr` exits
    /// zero exactly when everything committed reached the replica.
    ///
    /// # Errors
    /// [`CompatError::Process`] when it did not exit on the signal, or `lsr` did not drain.
    pub fn stop(mut self) -> Result<(), CompatError> {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill")
            .args(["-INT", &pid])
            .status()
            .map_err(CompatError::io("kill"))?;
        let mut status = None;
        let result = wait_until("replicate to exit", Duration::from_secs(40), || {
            status = self.child.try_wait().map_err(CompatError::io(&self.log))?;
            Ok(status.is_some())
        });
        let command = self.kind.command().to_owned();
        if !sent.success() || result.is_err() {
            return Err(CompatError::Process {
                command,
                detail: format!("did not stop on SIGINT: {}", self.log_tail()),
            });
        }
        match (self.kind, status) {
            (Kind::Rust, Some(code)) if !code.success() => Err(CompatError::Process {
                command,
                detail: format!("stopped with {code}: {}", self.log_tail()),
            }),
            (Kind::Go | Kind::Rust, _) => Ok(()),
        }
    }
}

impl Drop for Replicator {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            drop(self.child.kill());
            drop(self.child.wait());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A build replaced after it was pinned, as cargo replaces `target/debug/lsr`, leaves the
    /// pinned path whole and unchanged; the new build pins to another path, and pinning one
    /// build twice gives one path.
    #[test]
    fn a_pinned_build_outlives_the_next_build() {
        let dir = tempfile::tempdir().unwrap();
        let built = dir.path().join("lsr");
        fs::write(&built, b"first build").unwrap();
        let first = pin(&built).unwrap();
        assert_eq!(pin(&built).unwrap(), first, "one build, one pinned path");
        fs::remove_file(&built).unwrap();
        fs::write(&built, b"second build").unwrap();
        assert_eq!(fs::read(&first).unwrap(), b"first build");
        let second = pin(&built).unwrap();
        assert_ne!(second, first);
        assert_eq!(fs::read(&second).unwrap(), b"second build");
        let names: Vec<_> = fs::read_dir(dir.path().join("lsr-pinned"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names.len(), 2, "no link left behind: {names:?}");
    }

    /// A timeout gains the process's last log lines, enough to tell a stall from a slow
    /// machine; any other error is left as it was.
    #[test]
    fn a_timeout_carries_the_end_of_the_process_log() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("lsr.log");
        let text: Vec<String> = (1..=50).map(|n| format!("line {n}")).collect();
        fs::write(&log, text.join("\n")).unwrap();
        let child = Command::new("true").spawn().unwrap();
        let process = Replicator {
            child,
            log,
            kind: Kind::Rust,
        };
        let CompatError::Timeout(said) =
            process.explain(CompatError::Timeout("a staged file".into()))
        else {
            panic!("a timeout stays a timeout");
        };
        assert!(
            said.starts_with("a staged file; the lsr replicate log ends:"),
            "{said}"
        );
        assert!(
            said.contains("line 11\n") && said.ends_with("line 50"),
            "{said}"
        );
        assert!(!said.contains("line 10\n"), "{said}");
        let other = process.explain(CompatError::Fixture("x".into()));
        assert!(
            matches!(other, CompatError::Fixture(ref x) if x == "x"),
            "{other:?}"
        );
    }
}
