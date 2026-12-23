//! `lsr replicate` with `-exec` and with `addr`, run as real processes: the child starts
//! after the read lock, its exit drains and the daemon exits 0 or 1 as Go does, signals reach it;
//! `/metrics` and `/healthz` on exactly the address given, with their bounds. Every wait is
//! on a line the daemon (or its child) prints, a response, or the process ending.
//!
//! The `-exec` child is this test binary again, running [`sidecar::exec_child`] with its mode
//! in `LSR_EXEC_CHILD`, as Go's own tests use theirs (`TestShutdownExecHelper`).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use tempfile::TempDir;

use crate::common::{Daemon, database, kill, lsr, restores_to, rows, write};

/// The index of the first line holding `part`.
fn index(lines: &[String], part: &str) -> usize {
    lines
        .iter()
        .position(|l| l.contains(part))
        .unwrap_or_else(|| panic!("no {part:?} in {lines:#?}"))
}

/// One database at `dir/app.db` replicated to `dir/replica`, with `extra` top-level keys.
struct Setup {
    dir: TempDir,
    db: PathBuf,
    replica: PathBuf,
    config: PathBuf,
}

fn setup(extra: &str, db_keys: &str) -> Setup {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("app.db");
    let replica = dir.path().join("replica");
    let config = dir.path().join("litestream.yml");
    let text = format!(
        "{extra}dbs:\n  - path: {}\n{db_keys}    replica:\n      path: {}\n",
        db.display(),
        replica.display()
    );
    std::fs::write(&config, text).unwrap();
    Setup {
        dir,
        db,
        replica,
        config,
    }
}

// -exec ----------------------------------------------------------------------------

/// This test binary as the `-exec` child, in `mode`.
fn child_line() -> String {
    let exe = std::env::current_exe().unwrap();
    format!(
        "'{}' --exact sidecar::exec_child --nocapture --test-threads 1",
        exe.display()
    )
}

fn with_child(setup: &Setup, mode: &str, code: i32) -> Command {
    let mut command = lsr();
    command
        .args(["replicate", "-config"])
        .arg(&setup.config)
        .args(["-exec", &child_line()])
        .env("LSR_EXEC_CHILD", mode)
        .env("LSR_EXEC_DB", &setup.db)
        .env("LSR_EXEC_CODE", code.to_string());
    command
}

/// The child's side; does nothing unless the daemon started it. Modes: `read-lock` tries a
/// TRUNCATE checkpoint (BUSY while the daemon's read transaction is held), writes ten
/// rows and exits; `signal` waits for a signal and exits; `abort` waits for a signal
/// and then dies by SIGABRT, a signal the daemon did not send; `slow` waits for a signal
/// and exits a second later; `ignore` ignores
/// signals; `die` keeps the default actions; `exit` exits at once. Each prints
/// `child:` lines on stdout.
#[test]
fn exec_child() {
    let Ok(mode) = std::env::var("LSR_EXEC_CHILD") else {
        return;
    };
    let code: i32 = std::env::var("LSR_EXEC_CODE").unwrap().parse().unwrap();
    let say = |line: String| {
        let mut out = std::io::stdout().lock();
        writeln!(out, "child: {line}").unwrap();
        out.flush().unwrap();
    };
    match mode.as_str() {
        "read lock" => {
            let db = std::env::var("LSR_EXEC_DB").unwrap();
            let conn = database(Path::new(&db));
            // rusqlite waits 5 s on a busy lock by default; the answer is wanted now.
            conn.busy_timeout(Duration::ZERO).unwrap();
            let busy: i64 = conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
                .unwrap();
            say(format!("truncate busy={busy}"));
            write(&conn, 10);
            drop(conn);
            say("wrote".to_owned());
            std::process::exit(code);
        }
        "signal" | "abort" | "ignore" | "slow" => {
            use signal_hook::consts::{SIGINT, SIGTERM};
            let mut signals = signal_hook::iterator::Signals::new([SIGINT, SIGTERM]).unwrap();
            say(format!("ready pid={}", std::process::id()));
            for signal in signals.forever() {
                match mode.as_str() {
                    "signal" => {
                        say(format!("got {signal}"));
                        std::process::exit(code);
                    }
                    "slow" => {
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "the child is a real process that is slow to stop"
                        )]
                        std::thread::sleep(Duration::from_secs(1));
                        std::process::exit(code);
                    }
                    "abort" => {
                        say(format!("aborting on {signal}"));
                        std::process::abort();
                    }
                    _ => say(format!("ignored {signal}")),
                }
            }
        }
        "exit" => {
            say("exiting".to_owned());
            std::process::exit(code);
        }
        "die" => {
            say(format!("ready pid={}", std::process::id()));
            loop {
                std::thread::park();
            }
        }
        other => panic!("unknown mode {other}"),
    }
}

/// The child starts only once the daemon's read transaction pins the WAL (its TRUNCATE
/// is BUSY), its writes are drained when it exits, and the daemon exits as Go does: 0
/// for a child that exited 0, 1 for any other code (`replicate.go:92`, `main.go:97-103`),
/// with the child's own code in the log.
#[test]
fn the_child_runs_after_the_read_lock_and_its_exit_drains_then_exits_0_or_1_as_go() {
    for (code, exit) in [(0, 0), (7, 1)] {
        let setup = setup("", "");
        let app = database(&setup.db);
        write(&app, 20);
        let mut daemon = Daemon::spawn(with_child(&setup, "read lock", code));
        let (pinned, _) = daemon.wait_for(&["child: truncate busy=1"]);
        let (status, out) = daemon.finish();
        assert_eq!(status.code(), Some(exit), "{out:#?}");
        assert!(index(&out, "msg=\"initialized db\"") < pinned, "{out:#?}");
        let exited = index(&out, "msg=\"subprocess exited, litestream shutting down\"");
        assert!(index(&out, "child: wrote") < exited, "{out:#?}");
        assert!(exited < index(&out, "msg=\"database drained\""), "{out:#?}");
        assert!(
            out.iter()
                .any(|l| l.contains("msg=\"subprocess ended\"")
                    && l.contains(&format!("code={code}"))),
            "{out:#?}"
        );
        restores_to(setup.dir.path(), &setup.replica, &app);
        assert_eq!(rows(&app).len(), 30);
    }
}

/// SIGTERM and SIGINT reach the child; the daemon drains only after the child exits
/// (Go `main.go:140-153`), and the application's last writes are on the replica.
#[test]
fn a_signal_is_forwarded_and_the_drain_waits_for_the_child() {
    for (signal, number) in [("TERM", 15), ("INT", 2)] {
        let setup = setup("", "");
        let app = database(&setup.db);
        let mut daemon = Daemon::spawn(with_child(&setup, "signal", 0));
        daemon.wait_for(&["child: ready"]);
        write(&app, 12);
        daemon.signal(signal);
        let (status, out) = daemon.finish();
        assert_eq!(status.code(), Some(0), "{out:#?}");
        let got = index(&out, &format!("child: got {number}"));
        assert!(index(&out, "msg=\"signal received") < got, "{out:#?}");
        assert!(got < index(&out, "msg=\"database drained\""), "{out:#?}");
        restores_to(setup.dir.path(), &setup.replica, &app);
    }
}

/// A child that exits non-zero after the forwarded signal fails the run with 1, as Go's
/// "cannot wait for exec process" does (`replicate.go:150-153`).
#[test]
fn a_child_failing_after_the_forwarded_signal_exits_1() {
    let setup = setup("", "");
    drop(database(&setup.db));
    let mut daemon = Daemon::spawn(with_child(&setup, "signal", 3));
    daemon.wait_for(&["child: ready"]);
    daemon.signal("TERM");
    let (status, out) = daemon.finish();
    assert_eq!(status.code(), Some(1), "{out:#?}");
    index(&out, "child: got 15");
    assert!(
        out.iter()
            .any(|l| l.contains("msg=\"subprocess ended\"") && l.contains("code=3")),
        "{out:#?}"
    );
}

/// During a shutdown begun by a signal, a child that dies by any signal is clean, the
/// forwarded one or another (Go `replicate.go:152` checks only for "signal:"); a child
/// killed by a signal outside a shutdown fails the run with 1.
#[test]
fn a_child_dying_by_a_signal_is_clean_in_a_shutdown_and_exits_1_outside_one() {
    let setup = setup("", "");
    drop(database(&setup.db));
    for (mode, signal) in [("die", "number=15"), ("abort", "number=6")] {
        let mut daemon = Daemon::spawn(with_child(&setup, mode, 0));
        daemon.wait_for(&["child: ready"]);
        daemon.signal("TERM");
        let (status, out) = daemon.finish();
        assert_eq!(status.code(), Some(0), "{mode}: {out:#?}");
        let ended = &out[index(&out, "msg=\"subprocess ended\"")];
        assert!(ended.contains(signal), "{mode}: {ended}");
        assert!(ended.contains("during=shutdown"), "{mode}: {ended}");
    }

    let mut daemon = Daemon::spawn(with_child(&setup, "die", 0));
    let (_, ready) = daemon.wait_for(&["child: ready"]);
    let pid: u32 = ready.rsplit('=').next().unwrap().parse().unwrap();
    kill("KILL", pid);
    let (status, out) = daemon.finish();
    assert_eq!(status.code(), Some(1), "{out:#?}");
    let ended = &out[index(&out, "msg=\"subprocess ended\"")];
    assert!(
        ended.contains("number=9") && ended.contains("during=run"),
        "{ended}"
    );
    index(&out, "msg=\"database drained\"");
}

/// A child that exits 0 while a database did not start still fails the run with 1, as
/// Go joins the close error to the child's result.
#[test]
fn a_clean_child_with_a_database_that_did_not_start_exits_1() {
    let setup = setup("", "");
    std::fs::write(&setup.db, vec![0x5a_u8; 8192]).unwrap();
    let mut daemon = Daemon::spawn(with_child(&setup, "exit", 0));
    daemon.wait_for(&["child: exiting"]);
    let (status, out) = daemon.finish();
    assert_eq!(status.code(), Some(1), "{out:#?}");
    index(&out, "msg=\"database did not start\"");
    assert!(
        out.iter()
            .any(|l| l.contains("msg=\"subprocess ended\"") && l.contains("code=0")),
        "{out:#?}"
    );
}

/// Go bounds the whole shutdown, the child included, by `shutdown-timeout`: a child slower to
/// stop than `shutdown-sync-timeout` is waited for.
#[test]
fn a_slow_child_is_waited_for_within_shutdown_timeout() {
    let setup = setup("shutdown-sync-timeout: 200ms\nshutdown-timeout: 1m\n", "");
    drop(database(&setup.db));
    let mut daemon = Daemon::spawn(with_child(&setup, "slow", 0));
    daemon.wait_for(&["child: ready"]);
    daemon.signal("TERM");
    let (_, out) = daemon.finish();
    assert!(!out.iter().any(|l| l.contains("killing it")), "{out:#?}");
    let ended = &out[index(&out, "msg=\"subprocess ended\"")];
    assert!(ended.contains("code=0"), "{ended}");
}

/// A child that ignores the forwarded signal is killed at the shutdown deadline, as Go
/// kills it when its shutdown times out; the run is not clean.
#[test]
fn a_child_that_ignores_the_signal_is_killed_at_the_deadline() {
    let setup = setup(
        "shutdown-sync-timeout: 200ms\nshutdown-timeout: 200ms\n",
        "",
    );
    drop(database(&setup.db));
    let mut daemon = Daemon::spawn(with_child(&setup, "ignore", 0));
    daemon.wait_for(&["child: ready"]);
    daemon.signal("TERM");
    daemon.wait_for(&["child: ignored 15"]);
    let (status, out) = daemon.finish();
    assert_eq!(status.code(), Some(1), "{out:#?}");
    index(&out, "killing it");
    let ended = &out[index(&out, "msg=\"subprocess ended\"")];
    assert!(ended.contains("during=kill"), "{ended}");
}

/// What Go would run differently from what the line says is refused before any database
/// is touched; a program that cannot start ends the run after the drain.
#[test]
fn exec_lines_go_would_misread_are_refused() {
    let setup = setup("", "");
    drop(database(&setup.db));
    for line in ["myapp; rm -rf /tmp/x", "myapp 2>log", "myapp 'open", "  "] {
        let out = lsr()
            .args(["replicate", "-config"])
            .arg(&setup.config)
            .args(["-exec", line])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "{line:?}");
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(stderr.contains("exec command"), "{line:?}: {stderr}");
    }
    assert!(!setup.replica.exists());
    let with_key = setup.dir.path().join("exec.yml");
    let text = std::fs::read_to_string(&setup.config).unwrap();
    std::fs::write(&with_key, format!("exec: myapp\n{text}")).unwrap();
    let out = lsr()
        .args(["replicate", "-once", "-config"])
        .arg(&with_key)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));

    let mut command = lsr();
    command
        .args(["replicate", "-config"])
        .arg(&setup.config)
        .args(["-exec", "/nonexistent/lsr-test-program"]);
    let (status, out) = Daemon::spawn(command).finish();
    // Go returns "cannot start exec command" and exits 1 (`replicate.go:477`).
    assert_eq!(status.code(), Some(1), "{out:#?}");
    index(&out, "msg=\"cannot start exec command\"");
    index(&out, "msg=\"database drained\"");
}

// addr: /metrics and /healthz -------------------------------------------------------

/// One response: the status and the body.
fn get(addr: SocketAddr, request: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

fn fetch(addr: SocketAddr, path: &str) -> (u16, String) {
    get(addr, &format!("GET {path} HTTP/1.1\r\nHost: test\r\n\r\n"))
}

/// Asks until `done` holds: the health is written after the tick whose event was seen.
fn until(addr: SocketAddr, path: &str, done: impl Fn(u16, &str) -> bool) -> (u16, String) {
    let mut last = (0, String::new());
    for _ in 0..100_000 {
        let (status, body) = fetch(addr, path);
        if done(status, &body) {
            return (status, body);
        }
        last = (status, body);
    }
    panic!("{path} never matched; last was ({}): {}", last.0, last.1);
}

/// The address the daemon logs as bound.
fn bound(daemon: &mut Daemon) -> SocketAddr {
    let (_, line) = daemon.wait_for(&["msg=\"serving metrics on\""]);
    let addr = line
        .split(' ')
        .find_map(|field| field.strip_prefix("addr="))
        .unwrap();
    addr.parse().unwrap()
}

/// One sample of the text format.
#[derive(Debug)]
struct Sample {
    name: String,
    labels: BTreeMap<String, String>,
    value: f64,
}

/// A parser for the Prometheus text format, written for this test: every sample's family
/// is declared by a `# TYPE` line before it, label values are quoted with the format's
/// escapes, and every value is a number.
fn parse_metrics(text: &str) -> (BTreeMap<String, String>, Vec<Sample>) {
    let mut types = BTreeMap::new();
    let mut samples = Vec::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').unwrap();
            assert!(["counter", "gauge", "histogram"].contains(&kind), "{line}");
            types.insert(name.to_owned(), kind.to_owned());
            continue;
        }
        if line.starts_with("# HELP ") {
            continue;
        }
        let (series, value) = line.rsplit_once(' ').unwrap();
        let (name, labels) = match series.split_once('{') {
            None => (series, BTreeMap::new()),
            Some((name, rest)) => (name, parse_labels(rest.strip_suffix('}').unwrap())),
        };
        let family = ["_bucket", "_sum", "_count"]
            .iter()
            .find_map(|s| {
                name.strip_suffix(s)
                    .filter(|f| types.get(*f).is_some_and(|k| k == "histogram"))
            })
            .unwrap_or(name);
        assert!(types.contains_key(family), "no TYPE before {line}");
        samples.push(Sample {
            name: name.to_owned(),
            labels,
            value: value.parse().unwrap(),
        });
    }
    (types, samples)
}

fn parse_labels(text: &str) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::new();
    let mut chars = text.chars().peekable();
    while chars.peek().is_some() {
        let key: String = chars.by_ref().take_while(|c| *c != '=').collect();
        assert_eq!(chars.next(), Some('"'));
        let mut value = String::new();
        while let Some(c) = chars.next() {
            match c {
                '"' => break,
                '\\' => match chars.next().unwrap() {
                    'n' => value.push('\n'),
                    other => value.push(other),
                },
                c => value.push(c),
            }
        }
        labels.insert(key, value);
        if chars.peek() == Some(&',') {
            chars.next();
        }
    }
    labels
}

fn label_keys(sample: &Sample) -> Vec<&str> {
    sample.labels.keys().map(String::as_str).collect()
}

fn one<'a>(samples: &'a [Sample], name: &str, labels: &[(&str, &str)]) -> &'a Sample {
    samples
        .iter()
        .find(|s| {
            s.name == name
                && labels
                    .iter()
                    .all(|(k, v)| s.labels.get(*k).is_some_and(|got| got == v))
        })
        .unwrap_or_else(|| panic!("no {name} {labels:?} in {samples:#?}"))
}

/// `/metrics` parses and carries Go's series names and labels; `/healthz` is 200 with
/// every database running; only `GET` of the two paths is served; the listener is on
/// exactly the address given, and the log names it.
#[test]
fn metrics_and_health_are_served_on_exactly_the_given_address() {
    let setup = setup("addr: 127.0.0.1:0\n", "");
    let app = database(&setup.db);
    let mut command = lsr();
    command
        .args(["replicate", "-log-level", "debug", "-config"])
        .arg(&setup.config);
    let mut daemon = Daemon::spawn(command);
    let addr = bound(&mut daemon);
    assert!(addr.ip().is_loopback());
    daemon.wait_for(&["msg=\"initialized db\""]);
    write(&app, 10);
    daemon.wait_for(&["msg=uploaded"]);
    let db = setup.db.display().to_string();
    let (status, text) = until(addr, "/metrics", |_, text| {
        let (_, samples) = parse_metrics(text);
        samples
            .iter()
            .any(|s| s.name == "litestream_txid" && s.value > 0.0)
            && samples.iter().any(|s| {
                s.name == "litestream_replica_operation_total"
                    && s.labels.get("operation").is_some_and(|op| op == "PUT")
                    && s.value > 0.0
            })
    });
    assert_eq!(status, 200);
    go_s_series_are_there(&text, &db);
    // Every snapshot cause is listed, zeros included; the first sync staged one.
    let (_, samples) = parse_metrics(&text);
    let snapshots: Vec<_> = samples
        .iter()
        .filter(|s| s.name == "lsr_snapshots_total")
        .collect();
    assert_eq!(snapshots.len(), 11, "{text}");
    assert!(
        snapshots.iter().any(|s| {
            s.labels.get("cause").is_some_and(|c| c == "first_sync") && s.value >= 1.0
        }),
        "{text}"
    );

    let (status, body) = fetch(addr, "/healthz?verbose=1");
    assert_eq!(status, 200, "{body}");
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["dbs"][0]["path"], db.as_str());
    assert_eq!(health["dbs"][0]["state"], "running");
    assert!(health["dbs"][0]["synced_txid"].is_string(), "{body}");
    assert_eq!(health["dbs"][0]["degraded"], serde_json::json!([]));

    let post = get(addr, "POST /metrics HTTP/1.1\r\nHost: test\r\n\r\n");
    assert_eq!(post.0, 405);
    for path in ["/debug/pprof", "/debug/pprof/", "/debug/pprof/heap?debug=1"] {
        assert_eq!(
            fetch(addr, path),
            (404, lsr_sidecar::PPROF_NOT_SERVED.to_owned()),
            "{path}"
        );
    }
    assert_eq!(get(addr, "GET /metrics SPDY/3\r\n\r\n").0, 400);
    // Linux routes all of 127/8 to the loopback: a listener on every interface would
    // answer here too.
    #[cfg(target_os = "linux")]
    {
        let other = SocketAddr::from(([127, 0, 0, 2], addr.port()));
        assert!(TcpStream::connect(other).is_err(), "{other} answered");
    }
    daemon.signal("TERM");
    let (status, out) = daemon.finish();
    assert_eq!(status.code(), Some(0), "{out:#?}");
}

/// Go's series, types and label sets, and a few of the new ones, for database `db`.
fn go_s_series_are_there(text: &str, db: &str) {
    let (types, samples) = parse_metrics(text);
    for (name, kind) in [
        ("litestream_db_size", "gauge"),
        ("litestream_txid", "gauge"),
        ("litestream_sync_count", "counter"),
        ("litestream_replica_operation_total", "counter"),
        ("litestream_replica_operation_bytes", "counter"),
        ("litestream_replica_operation_duration_seconds", "histogram"),
        ("litestream_wal_size", "gauge"),
        ("litestream_total_wal_bytes", "counter"),
        ("litestream_sync_error_count", "counter"),
        ("litestream_sync_seconds", "counter"),
        ("litestream_disk_full", "gauge"),
        ("litestream_checkpoint_count", "counter"),
        ("litestream_checkpoint_error_count", "counter"),
        ("litestream_checkpoint_seconds", "counter"),
    ] {
        assert_eq!(types.get(name).map(String::as_str), Some(kind), "{name}");
    }
    for name in [
        "litestream_db_size",
        "litestream_txid",
        "litestream_sync_count",
        "litestream_wal_size",
        "litestream_total_wal_bytes",
        "litestream_sync_error_count",
        "litestream_sync_seconds",
        "litestream_disk_full",
    ] {
        assert_eq!(label_keys(one(&samples, name, &[("db", db)])), ["db"]);
    }
    go_s_sync_and_checkpoint_values(&samples, db);
    let put = [("replica_type", "file"), ("operation", "PUT")];
    let total = one(&samples, "litestream_replica_operation_total", &put);
    assert_eq!(label_keys(total), ["operation", "replica_type"]);
    assert!(one(&samples, "litestream_replica_operation_bytes", &put).value > 0.0);
    let count = one(
        &samples,
        "litestream_replica_operation_duration_seconds_count",
        &put,
    );
    assert!((count.value - total.value).abs() < f64::EPSILON);
    one(
        &samples,
        "lsr_db_state",
        &[("db", db), ("state", "running")],
    );
    one(&samples, "lsr_unreplicated_age_seconds", &[("db", db)]);
    one(&samples, "lsr_wal_bytes", &[("db", db)]);
}

/// The sync, WAL and checkpoint series after a synced write: counted, with Go's labels.
fn go_s_sync_and_checkpoint_values(samples: &[Sample], db: &str) {
    // The write synced: its frames are counted and the WAL read past its header.
    for name in [
        "litestream_sync_count",
        "litestream_total_wal_bytes",
        "litestream_wal_size",
    ] {
        assert!(one(samples, name, &[("db", db)]).value > 0.0, "{name}");
    }
    assert!(
        one(samples, "litestream_disk_full", &[("db", db)])
            .value
            .abs()
            < f64::EPSILON
    );
    for mode in ["PASSIVE", "FULL", "TRUNCATE"] {
        let labels = [("db", db), ("mode", mode)];
        for name in [
            "litestream_checkpoint_count",
            "litestream_checkpoint_error_count",
            "litestream_checkpoint_seconds",
        ] {
            assert_eq!(label_keys(one(samples, name, &labels)), ["db", "mode"]);
        }
    }
}

/// An empty host is every interface, as Go binds it, and the log says so rather than
/// Go's `localhost`.
#[test]
fn an_empty_host_binds_every_interface_and_the_log_says_which() {
    let setup = setup("addr: \":0\"\n", "");
    drop(database(&setup.db));
    let mut command = lsr();
    command.args(["replicate", "-config"]).arg(&setup.config);
    let mut daemon = Daemon::spawn(command);
    let addr = bound(&mut daemon);
    assert!(addr.ip().is_unspecified(), "{addr}");
    let local = SocketAddr::from(([127, 0, 0, 1], addr.port()));
    assert_eq!(fetch(local, "/healthz").0, 200);
    daemon.signal("TERM");
    assert_eq!(daemon.finish().0.code(), Some(0));
    let bad = setup.dir.path().join("bad.yml");
    let text = std::fs::read_to_string(&setup.config).unwrap();
    std::fs::write(&bad, text.replace("addr: \":0\"", "addr: localhost")).unwrap();
    let out = lsr()
        .args(["replicate", "-config"])
        .arg(&bad)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("must specify port"), "{stderr}");
}

/// Starts the daemon on `setup`, waits for `ready` in `/healthz`, and stops it.
fn run_until(setup: &Setup, ready: impl Fn(&serde_json::Value) -> bool) -> (String, String) {
    let mut command = lsr();
    command.args(["replicate", "-config"]).arg(&setup.config);
    let mut daemon = Daemon::spawn(command);
    let addr = bound(&mut daemon);
    let (_, body) = until(addr, "/healthz", |_, body| {
        serde_json::from_str(body).is_ok_and(|health| ready(&health))
    });
    let (_, text) = fetch(addr, "/metrics");
    daemon.signal("TERM");
    let (status, out) = daemon.finish();
    assert_eq!(status.code(), Some(0), "{out:#?}");
    (body, text)
}

/// A journal file an earlier build left in the meta directory is ignored: replication goes on,
/// nothing reports it, and the file is left as it was (`docs/decisions/D173.md`).
#[test]
fn an_old_engine_journal_file_is_ignored() {
    let setup = setup("addr: 127.0.0.1:0\n", "    monitor-interval: 20ms\n");
    let app = database(&setup.db);
    write(&app, 5);
    drop(app);
    let meta = setup.dir.path().join(".app.db-litestream");
    std::fs::create_dir_all(&meta).unwrap();
    let old = meta.join("lsr-journal");
    std::fs::write(
        &old,
        b"an earlier build's journal, in no format this one reads",
    )
    .unwrap();
    let replicated = |h: &serde_json::Value| h["dbs"][0]["replicated_txid"].is_string();
    let (body, text) = run_until(&setup, replicated);
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["status"], "ok", "{body}");
    assert!(health["dbs"][0].get("journal").is_none(), "{body}");
    assert!(!text.contains("journal"), "{text}");
    assert_eq!(
        std::fs::read(&old).unwrap(),
        b"an earlier build's journal, in no format this one reads"
    );
}

/// The WAL deleted under the daemon: a task degrades (200, in both outputs with its cause
/// and task).
#[test]
fn health_is_200_while_degraded() {
    let setup = setup(
        "addr: 127.0.0.1:0\nshutdown-sync-timeout: 100ms\n",
        "    monitor-interval: 20ms\n",
    );
    let app = database(&setup.db);
    write(&app, 5);
    drop(app);
    let mut command = lsr();
    command.args(["replicate", "-config"]).arg(&setup.config);
    let mut daemon = Daemon::spawn(command);
    let addr = bound(&mut daemon);
    daemon.wait_for(&["msg=\"initialized db\""]);
    assert_eq!(fetch(addr, "/healthz").0, 200);
    std::fs::remove_file(format!("{}-wal", setup.db.display())).unwrap();
    let db = setup.db.display().to_string();
    daemon.wait_for(&["msg=\"replication degraded\"", "WalUnlinked"]);
    let (status, body) = until(addr, "/healthz", |_, body| body.contains("wal_unlinked"));
    assert_eq!(status, 200, "{body}");
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    let degraded = &health["dbs"][0]["degraded"][0];
    assert_eq!(degraded["cause"], "wal_unlinked");
    let task = degraded["task"].as_str().unwrap().to_owned();
    let (_, text) = fetch(addr, "/metrics");
    let (_, samples) = parse_metrics(&text);
    let labels = [
        ("db", db.as_str()),
        ("task", &task),
        ("cause", "wal_unlinked"),
    ];
    assert!((one(&samples, "lsr_degraded", &labels).value - 1.0).abs() < f64::EPSILON);
    daemon.signal("TERM");
    let (status, out) = daemon.finish();
    assert_ne!(status.code(), Some(0), "{out:#?}");
}

/// A connection past the bound is answered 503 while every place is held. The server takes
/// places in the order it accepts connections, which is not always the order they were
/// made, and a connection whose thread could not start (a loaded host) is closed and gives
/// its place back. So a probe may be served (200): then every held connection the server
/// closed is replaced, and the probe repeated, a bounded number of times.
fn assert_refused_while_every_place_is_held(addr: SocketAddr) {
    // Two more than the bound: the two connections before may still hold their places
    // for a moment after their answers arrived.
    let mut held: Vec<TcpStream> = (0..lsr_sidecar::MAX_CONNECTIONS + 2)
        .map(|_| TcpStream::connect(addr).unwrap())
        .collect();
    let mut answers = Vec::new();
    for _ in 0..1_000 {
        match try_get(addr, "GET /healthz HTTP/1.1\r\nHost: test\r\n\r\n") {
            Some((503, body)) => {
                assert!(body.contains("too many connections"), "{body}");
                drop(held);
                return;
            }
            other => answers.push(other.map(|(status, _)| status)),
        }
        for stream in &mut held {
            if closed_by_peer(stream) {
                *stream = TcpStream::connect(addr).unwrap();
            }
        }
        std::thread::yield_now();
    }
    panic!("never refused with every place held: {answers:?}");
}

/// Whether the peer has closed `stream`: a read that returns end of file or an error at once.
fn closed_by_peer(stream: &TcpStream) -> bool {
    stream.set_nonblocking(true).unwrap();
    let mut byte = [0_u8; 1];
    let closed = match (&*stream).read(&mut byte) {
        Ok(0) => true,
        Ok(_) => false,
        Err(err) => err.kind() != std::io::ErrorKind::WouldBlock,
    };
    stream.set_nonblocking(false).unwrap();
    closed
}

/// [`get`], or `None` when the server closed the connection unanswered (a reset): past
/// both of its bounds it closes without an answer, and places come back only as the
/// threads that held them notice their peer is gone.
fn try_get(addr: SocketAddr, request: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(addr).ok()?;
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let (head, body) = response.split_once("\r\n\r\n")?;
    let status = head.split(' ').nth(1)?.parse().ok()?;
    Some((status, body.to_owned()))
}

/// A request head past the bound is answered 431 from a fixed buffer, and a connection
/// past the bound is answered 503; the server keeps serving afterwards.
#[test]
fn an_oversized_request_and_too_many_connections_are_refused() {
    let setup = setup("addr: 127.0.0.1:0\n", "");
    drop(database(&setup.db));
    let mut command = lsr();
    command.args(["replicate", "-config"]).arg(&setup.config);
    let mut daemon = Daemon::spawn(command);
    let addr = bound(&mut daemon);
    let long = format!(
        "GET /metrics HTTP/1.1\r\nX-Padding: {}\r\n",
        "a".repeat(lsr_sidecar::MAX_REQUEST)
    );
    assert_eq!(get(addr, &long).0, 431);
    assert_eq!(fetch(addr, "/healthz").0, 200);

    assert_refused_while_every_place_is_held(addr);
    // The held places come back as their threads see the peers gone; until then a probe
    // may be refused or closed unanswered.
    let served = (0..100_000).any(|_| {
        matches!(
            try_get(addr, "GET /healthz HTTP/1.1\r\nHost: test\r\n\r\n"),
            Some((200, _))
        )
    });
    assert!(
        served,
        "never served again after the held connections closed"
    );
    daemon.signal("TERM");
    assert_eq!(daemon.finish().0.code(), Some(0));
}

// fail-stop ----------------------------------------------------------------------------

/// `stop-app` was removed (`docs/decisions/D603.md`): a config that asks for it is refused.
#[test]
fn stop_app_is_refused() {
    let alone = setup("litestream-rs:\n  if-replication-stops: stop-app\n", "");
    let out = lsr()
        .args(["config", "check"])
        .arg(&alone.config)
        .output()
        .unwrap();
    assert_ne!(out.status.code(), Some(0), "{out:?}");
}

/// The `-exec` child starts once the boot has decided how to start, before its snapshot is
/// staged (`docs/decisions/D201.md`). The test holds the database's write lock over a WAL with no
/// header, so the first snapshot cannot be taken (it must write once to give the WAL a header);
/// the boot needs no write, decides, and the child starts while the replica is still empty.
/// Once the lock goes the snapshot is taken, and the drain the child's exit starts restores
/// every row.
#[test]
fn the_child_starts_before_the_boot_snapshot_is_staged() {
    let setup = setup("addr: 127.0.0.1:0\n", "    monitor-interval: 20ms\n");
    let app = database(&setup.db);
    write(&app, 5);
    // The replicator's own tables, which it would otherwise create with a write at open.
    app.execute_batch(
        "CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER);
         CREATE TABLE _litestream_lock (id INTEGER);",
    )
    .unwrap();
    drop(app);
    let holder = rusqlite::Connection::open(&setup.db).unwrap();
    holder.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut daemon = Daemon::spawn(with_child(&setup, "signal", 0));
    daemon.wait_for(&["child: ready"]);
    assert_eq!(
        ltx_files(&setup.replica),
        0,
        "the boot snapshot is not on the replica yet"
    );
    holder.execute_batch("ROLLBACK").unwrap();
    drop(holder);
    daemon.signal("TERM");
    let (status, out) = daemon.finish();
    assert_eq!(status.code(), Some(0), "{out:#?}");
    let child = index(&out, "child: ready");
    let decided = index(&out, "snapshot required");
    assert!(decided < child, "{out:#?}");
    restores_to(setup.dir.path(), &setup.replica, &database(&setup.db));
}

/// Advances `setup.replica` from a second writer (`other.db`) past `setup.db`'s meta directory
/// so the next start of `lsr replicate` on `setup.db` stops at boot with `other_writer`.
fn seed_other_writer(setup: &Setup, app: &rusqlite::Connection) {
    write(app, 1);
    app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    let out = lsr()
        .args(["replicate", "-once", "-config"])
        .arg(&setup.config)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");

    let other = setup.dir.path().join("other.db");
    std::fs::copy(&setup.db, &other).unwrap();
    let meta = setup.dir.path().join(".app.db-litestream");
    let other_meta = setup.dir.path().join(".other.db-litestream");
    copy_dir(&meta, &other_meta);

    let other_conn = database(&other);
    write(&other_conn, 99);
    drop(other_conn);
    let url = format!("file://{}", setup.replica.display());
    let out = lsr()
        .args(["replicate", "-once"])
        .arg(&other)
        .arg(&url)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Plain `lsr replicate` without `-exec` defaults an unset `if-replication-stops` to `report`:
/// a stop at boot (`other_writer`) reports 503 on `/healthz` and never holds a live
/// application's writes (`docs/decisions/D744.md`).
#[test]
fn plain_sidecar_defaults_to_report_and_does_not_hold_writes() {
    let setup = setup("addr: 127.0.0.1:0\n", "    monitor-interval: 20ms\n");
    let app = database(&setup.db);
    seed_other_writer(&setup, &app);
    let mut command = lsr();
    command.args(["replicate", "-config"]).arg(&setup.config);
    let mut daemon = Daemon::spawn(command);
    let addr = bound(&mut daemon);
    let (status, body) = until(addr, "/healthz", |status, body| {
        status == 503 && body.contains("other_writer")
    });
    assert_eq!(status, 503, "{body}");

    // Writes go through with zero busy timeout: the replicator holds no write lock.
    app.busy_timeout(Duration::ZERO).unwrap();
    app.execute_batch("BEGIN IMMEDIATE; INSERT INTO t (v) VALUES (99); COMMIT;")
        .unwrap();

    daemon.signal("TERM");
    let (_, out) = daemon.finish();
    assert!(
        !out.iter().any(|l| l.contains("writes blocked")),
        "plain sidecar must not block writes by default: {out:#?}"
    );
}

/// Plain `lsr replicate` still honors an explicit `if-replication-stops: hold-start`: a stop at
/// boot holds the database's write lock until the replicator exits.
#[test]
fn plain_sidecar_honors_explicit_hold_start() {
    let setup = setup(
        "addr: 127.0.0.1:0\nlitestream-rs:\n  if-replication-stops: hold-start\n",
        "    monitor-interval: 20ms\n",
    );
    let app = database(&setup.db);
    seed_other_writer(&setup, &app);
    let mut command = lsr();
    command.args(["replicate", "-config"]).arg(&setup.config);
    let mut daemon = Daemon::spawn(command);
    let addr = bound(&mut daemon);
    let (status, body) = until(addr, "/healthz", |status, body| {
        status == 503 && body.contains("other_writer")
    });
    assert_eq!(status, 503, "{body}");
    daemon.wait_for(&["writes blocked"]);

    app.busy_timeout(Duration::ZERO).unwrap();
    let err = app.execute_batch("BEGIN IMMEDIATE").unwrap_err();
    assert!(
        matches!(
            err,
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error {
                    code: rusqlite::ErrorCode::DatabaseBusy,
                    ..
                },
                _
            )
        ),
        "expected SQLITE_BUSY while hold-start is active, got {err:?}"
    );

    daemon.signal("TERM");
    let _ = daemon.finish();
}

/// `lsr replicate -exec` still defaults an unset `if-replication-stops` to `hold-start`: a stop
/// at boot refuses to start the child and exits with `AppStopped` (4) on shutdown.
#[test]
fn exec_defaults_to_hold_start_and_refuses_child_start() {
    let setup = setup("addr: 127.0.0.1:0\n", "    monitor-interval: 20ms\n");
    let app = database(&setup.db);
    seed_other_writer(&setup, &app);
    drop(app);
    let mut daemon = Daemon::spawn(with_child(&setup, "signal", 0));
    let addr = bound(&mut daemon);
    let (status, body) = until(addr, "/healthz", |status, body| {
        status == 503 && body.contains("other_writer")
    });
    assert_eq!(status, 503, "{body}");
    daemon.wait_for(&["start refused"]);

    daemon.signal("TERM");
    let (exit, out) = daemon.finish();
    assert_eq!(exit.code(), Some(4), "{out:#?}");
    assert!(
        !out.iter().any(|l| l.contains("child: ready")),
        "child must not start when hold-start trips: {out:#?}"
    );
}

/// A database that is missing and could not be restored does not start the `-exec` child, which
/// would create an empty one in its place: the run ends with exit 1 before it, as Go's does.
#[test]
fn exec_child_does_not_start_after_a_failed_restore() {
    let setup = setup("", "    restore-if-db-not-exists: true\n");
    // A snapshot that is no LTX file: the restore plans it and fails to read it.
    let level = setup.replica.join("ltx/9");
    std::fs::create_dir_all(&level).unwrap();
    let snapshot = level.join("0000000000000001-0000000000000001.ltx");
    std::fs::write(snapshot, [0_u8; 512]).unwrap();

    let (exit, out) = Daemon::spawn(with_child(&setup, "exit", 0)).finish();
    index(&out, "msg=\"restore failed\"");
    assert!(!out.iter().any(|l| l.contains("child: ")), "{out:#?}");
    assert_eq!(exit.code(), Some(1), "{out:#?}");
    assert!(!setup.db.exists());
}

/// How many LTX files are under `dir`, at any depth.
fn ltx_files(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .map(|entry| entry.unwrap().path())
        .map(|path| {
            if path.is_dir() {
                ltx_files(&path)
            } else {
                usize::from(path.extension().is_some_and(|ext| ext == "ltx"))
            }
        })
        .sum()
}
