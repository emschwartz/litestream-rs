//! Lines as Go's slog handlers write them.

use super::*;

/// slog's `TextHandler` output for the same record, byte for byte.
#[test]
fn text_lines_are_slog_s() {
    let line = text_line(
        "2026-11-21T10:00:00.000Z",
        LogLevel::Info,
        "initialized db",
        &[("path", "/data/app.db".into()), ("n", 3_u64.into())],
    );
    assert_eq!(
        line,
        "time=2026-11-21T10:00:00.000Z level=INFO msg=\"initialized db\" path=/data/app.db n=3\n"
    );
    let line = text_line(
        "t",
        LogLevel::Trace,
        "x",
        &[
            ("a", "".into()),
            ("b", "k=v \"q\"\n".into()),
            ("c", true.into()),
        ],
    );
    assert_eq!(
        line,
        "time=t level=TRACE msg=x a=\"\" b=\"k=v \\\"q\\\"\\n\" c=true\n"
    );
}

/// slog's `JSONHandler` output for the same record.
#[test]
fn json_lines_are_slog_s() {
    let line = json_line(
        "2026-11-21T10:00:00.000Z",
        LogLevel::Warn,
        "replication degraded",
        &[
            ("db", "app.db".into()),
            ("n", 7_u64.into()),
            ("ok", false.into()),
        ],
    );
    assert_eq!(
        line,
        "{\"time\":\"2026-11-21T10:00:00.000Z\",\"level\":\"WARN\",\"msg\":\"replication degraded\",\"db\":\"app.db\",\"n\":7,\"ok\":false}\n"
    );
    assert_eq!(
        json_line("t", LogLevel::Error, "a\"b\u{1}", &[]),
        "{\"time\":\"t\",\"level\":\"ERROR\",\"msg\":\"a\\\"b\\u0001\"}\n"
    );
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct At;

impl Clock for At {
    fn now(&self) -> lsr_ltx::Timestamp {
        lsr_ltx::Timestamp::from_unix_millis(0)
    }
}

#[test]
fn lines_below_the_level_are_dropped_and_events_carry_the_database_and_cause() {
    let out = Captured::default();
    let log = Arc::new(Logger::to(
        LogLevel::Info,
        LogFormat::Text,
        Arc::new(At),
        Box::new(out.clone()),
    ));
    log.log(LogLevel::Debug, "hidden", &[]);
    let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
    events.event(&Event::Engine(EngineEvent::Idle));
    events.event(&Event::Engine(EngineEvent::Resnapshot(
        lsr_core::SnapshotCause::OperatorRequested,
    )));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        text,
        "time=1970-01-01T00:00:00.000Z level=INFO msg=\"snapshot required\" db=app.db cause=OperatorRequested\n"
    );
}

/// A stop that found application connections still open warns with the cost: the next start
/// uploads the whole database.
#[test]
fn connections_still_open_at_a_stop_warn_with_the_cost() {
    let out = Captured::default();
    let log = Arc::new(Logger::to(
        LogLevel::Info,
        LogFormat::Text,
        Arc::new(At),
        Box::new(out.clone()),
    ));
    let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
    events.event(&Event::ConnectionsStillOpen { open: 2 });
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        text,
        "time=1970-01-01T00:00:00.000Z level=WARN msg=\"application connections were still open at the stop; the last to close deletes the WAL, and the next start uploads the whole database as a snapshot\" db=app.db open=2\n"
    );
}

/// A refused bucket says why and what to do, whichever refusal it is, in the degraded line, the
/// stopped line and `/healthz`; `cause` keeps its name.
#[test]
fn a_refused_bucket_is_logged_with_its_whole_text() {
    use lsr_replica::RootRefusal;
    for why in [
        RootRefusal::DropsSlash,
        RootRefusal::Dot,
        RootRefusal::SlashAndClean,
        RootRefusal::SlashAndDot,
        RootRefusal::CleanAndDot,
        RootRefusal::All,
        RootRefusal::Undecided(lsr_core::RootLayout::Clean),
    ] {
        let out = Captured::default();
        let log = Arc::new(Logger::to(
            LogLevel::Info,
            LogFormat::Text,
            Arc::new(At),
            Box::new(out.clone()),
        ));
        let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
        events.event(&Event::Engine(EngineEvent::Degraded {
            task: Task::Sync,
            since: lsr_ltx::Timestamp::from_unix_millis(0),
            cause: DegradedCause::RootRefused(why),
            until: lsr_ltx::Timestamp::from_unix_millis(1000),
        }));
        events.event(&Event::Stopped(StopCause::RootRefused(why)));
        let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        assert_eq!(
            text,
            format!(
                "time=1970-01-01T00:00:00.000Z level=WARN msg=\"replication degraded\" db=app.db task=Sync cause=RemoteCorrupt error=\"{why}\" retry_at=1970-01-01T00:00:01.000Z\ntime=1970-01-01T00:00:00.000Z level=ERROR msg=\"replication stopped\" db=app.db cause=RemoteCorrupt error=\"{why}\"\n"
            )
        );
        let cause = DegradedCause::RootRefused(why);
        assert_eq!(crate::health::cause_name(cause), "remote_corrupt");
        assert_eq!(crate::health::cause_detail(cause, None), why.to_string());
    }
}

/// A replica file maintenance could not merge is a warning naming the key, before the tick's
/// degraded line, so an operator knows which object to look at.
#[test]
fn an_input_maintenance_could_not_merge_is_a_warning_naming_the_file() {
    let out = Captured::default();
    let log = Arc::new(Logger::to(
        LogLevel::Info,
        LogFormat::Text,
        Arc::new(At),
        Box::new(out.clone()),
    ));
    let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
    let key = lsr_core::FileKey::staged(lsr_ltx::Txid::new(6).unwrap());
    events.event(&Event::Engine(EngineEvent::CorruptInput {
        key,
        seam: None,
    }));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        text,
        format!(
            "time=1970-01-01T00:00:00.000Z level=WARN msg=\"maintenance could not merge a replica file; it is damaged or holds history no database wrote\" db=app.db key={key}\n"
        )
    );
}

/// A file that does not follow the one before it is named with that one and what clears it.
#[test]
fn an_input_that_does_not_follow_the_one_before_it_names_both_files() {
    let out = Captured::default();
    let log = Arc::new(Logger::to(
        LogLevel::Info,
        LogFormat::Text,
        Arc::new(At),
        Box::new(out.clone()),
    ));
    let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
    let staged = |n| lsr_core::FileKey::staged(lsr_ltx::Txid::new(n).unwrap());
    let at = |offset| lsr_ltx::WalOrigin::new(offset, 536, 7, 9).unwrap();
    let seam = lsr_core::WalSeam {
        previous: staged(5),
        ended: at(1104),
        starts: at(2176),
    };
    events.event(&Event::Engine(EngineEvent::CorruptInput {
        key: staged(6),
        seam: Some(seam),
    }));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    let line = format!(
        "level=WARN msg=\"maintenance could not merge a replica file; it does not follow the file before it\" db=app.db key={} why=\"{seam}\"",
        staged(6)
    );
    assert!(text.contains(&line), "{text}");
    assert!(text.contains(&staged(5).to_string()));
    assert!(text.contains(crate::health::SEAM_REMEDY), "{text}");
}

/// The line for the application's checkpoints says a checkpoint ran only when one did: a WAL
/// that grew with nothing copied is reported as that, and a skipped checkpoint of our own is
/// a debug line, not a retry.
#[test]
fn a_stalled_wal_is_not_logged_as_an_application_checkpoint() {
    let ran = "the application checkpointed the database";
    assert_eq!(
        app_checkpoint_message(AppCheckpoint::Backfilled { from: 1, to: 9 }),
        ran
    );
    assert_eq!(app_checkpoint_message(AppCheckpoint::Restarted), ran);
    let out = Captured::default();
    let log = Arc::new(Logger::to(
        LogLevel::Debug,
        LogFormat::Text,
        Arc::new(At),
        Box::new(out.clone()),
    ));
    let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
    events.event(&Event::AppCheckpoint {
        seen: AppCheckpoint::Stalled { frames: 4616 },
        total: 1,
    });
    events.event(&Event::Engine(EngineEvent::CheckpointDeferred {
        until: lsr_ltx::Timestamp::from_unix_millis(10),
    }));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        text,
        "time=1970-01-01T00:00:00.000Z level=WARN msg=\"the WAL grew past the application's automatic checkpoint threshold with nothing new checkpointed\" db=app.db seen=\"Stalled { frames: 4616 }\" total=1\n\
         time=1970-01-01T00:00:00.000Z level=DEBUG msg=\"checkpoint skipped: the database's write lock is busy\" db=app.db retry_at=1970-01-01T00:00:00.010Z\n"
    );
}

/// A retry names who waits it out, so an operator can tell a failure that counts toward a stall
/// from one a maintenance level waits out.
#[test]
fn a_retry_logs_who_waits() {
    let out = Captured::default();
    let log = Arc::new(Logger::to(
        LogLevel::Debug,
        LogFormat::Text,
        Arc::new(At),
        Box::new(out.clone()),
    ));
    let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
    events.event(&Event::Engine(EngineEvent::Retrying {
        waits: lsr_core::Waits::Task(lsr_core::Task::Upload),
        fault: lsr_core::Fault::StoreTransient,
        until: lsr_ltx::Timestamp::from_unix_millis(10),
    }));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        text,
        "time=1970-01-01T00:00:00.000Z level=WARN msg=retrying db=app.db error=StoreTransient waits=Task(Upload) retry_at=1970-01-01T00:00:00.010Z\n"
    );
}

/// The refusal's text is the operator's instruction, approved word for word.
#[test]
fn a_refusal_logs_the_approved_text() {
    let txid = Txid::new(0x2a).unwrap();
    assert_eq!(
        refused_message(txid),
        format!(
            "replicate refused: the replica holds transactions up to {txid} that this database has no record of writing. Another replicator may be using this prefix. If this database is the right one, run `lsr trust-local <db> --replica <url>` and start again. If the replica is the right one, restore from it with `lsr restore`."
        )
    );
}

/// A boot that found the database ahead of the replica warns, naming the replica's newest
/// transaction in the text and in a field of its own.
#[test]
fn a_boot_ahead_of_the_replica_warns_and_names_its_newest_transaction() {
    let out = Captured::default();
    let log = Arc::new(Logger::to(
        LogLevel::Info,
        LogFormat::Text,
        Arc::new(At),
        Box::new(out.clone()),
    ));
    let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
    let tip = Txid::new(0x2a).unwrap();
    events.event(&Event::Engine(EngineEvent::Booted {
        cause: Some(SnapshotCause::AheadOfReplica { tip }),
    }));
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    let msg = ahead_message(tip);
    assert_eq!(
        msg,
        format!(
            "the meta directory has no record of the replica's newest transaction {tip}. This database's replicator counter is not below the replica's, so it is replicated as that state plus commits that never reached the replica, starting with a snapshot above {tip}. If it is an older copy of the database that shows no lower counter, the commits the replica holds after it leave the newest state and stay reachable by transaction id until retention removes them. If another replicator writes to this prefix, stop it."
        )
    );
    assert!(
        text.starts_with("time=1970-01-01T00:00:00.000Z level=WARN msg="),
        "{text}"
    );
    assert!(text.ends_with(" db=app.db tip=42\n"), "{text}");
}
/// Go logs a finished compaction and a finished snapshot at info level with its own message and
/// attribute names (`store.go:828`, `store.go:849`), and a deploy script may grep for either:
/// the same events here carry the same text, level and keys, and the database's name beside.
#[test]
fn a_compaction_and_a_snapshot_are_logged_as_go_logs_them() {
    use lsr_core::{FileInfo, FileKey, Level, ListedTime, MaintainedEvent};
    use lsr_ltx::TxidRange;
    let info = |level: u8, min: u64, max: u64, size: u64| FileInfo {
        key: FileKey::new(
            Level::new(level).unwrap(),
            TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap(),
        ),
        size,
        listed: ListedTime::LastModified(lsr_ltx::Timestamp::from_unix_millis(0)),
    };
    let run = |format: LogFormat, event: MaintainedEvent| {
        let out = Captured::default();
        let log = Arc::new(Logger::to(
            LogLevel::Info,
            format,
            Arc::new(At),
            Box::new(out.clone()),
        ));
        let mut events = DbEvents::new(Arc::clone(&log), Path::new("/data/app.db"));
        events.event(&Event::Engine(EngineEvent::Maintained { event }));
        String::from_utf8(out.0.lock().unwrap().clone()).unwrap()
    };
    let compacted = MaintainedEvent::Compacted(info(1, 2, 0x1a, 9693));
    assert_eq!(
        run(LogFormat::Text, compacted.clone()),
        "time=1970-01-01T00:00:00.000Z level=INFO msg=\"compaction complete\" system=store db=app.db ltx_level=1 txid.min=0000000000000002 txid.max=000000000000001a size=9693\n"
    );
    assert_eq!(
        run(LogFormat::Json, compacted),
        "{\"time\":\"1970-01-01T00:00:00.000Z\",\"level\":\"INFO\",\"msg\":\"compaction complete\",\"system\":\"store\",\"db\":\"app.db\",\"ltx_level\":1,\"txid\":{\"min\":\"0000000000000002\",\"max\":\"000000000000001a\"},\"size\":9693}\n"
    );
    let snapshot = MaintainedEvent::Snapshot(info(9, 1, 7, 28231));
    assert_eq!(
        run(LogFormat::Text, snapshot),
        "time=1970-01-01T00:00:00.000Z level=INFO msg=\"snapshot complete\" system=store db=app.db txid=0000000000000007 size=28231\n"
    );
    // The other maintenance steps stay below info.
    assert_eq!(run(LogFormat::Text, MaintainedEvent::Deleted(3)), "");
}

/// No line repeats a key: a reader that keeps the last of two `level` keys reads a compaction's
/// level as the line's severity. Go from v0.5.19 names the compaction level `ltx_level` and the
/// start line's configured level `log_level`. Every line written goes through this check
/// (`Logger::log`), so a test that logs a repeated key fails.
#[test]
fn no_line_repeats_a_key() {
    assert!(keys_unique(&[
        ("system", "store".into()),
        ("ltx_level", 1_u64.into()),
        ("txid.min", "1".into()),
        ("txid.max", "2".into()),
        ("size", 3_u64.into()),
    ]));
    for repeated in [
        vec![("level", Value::from(1_u64))],
        vec![("time", Value::from("t"))],
        vec![("msg", Value::from("m"))],
        vec![("db", Value::from("a")), ("db", Value::from("b"))],
        vec![("txid", Value::from("1")), ("txid.min", Value::from("1"))],
        vec![
            ("txid.min", Value::from("1")),
            ("size", Value::from(1_u64)),
            ("txid.max", Value::from("2")),
        ],
        vec![
            ("txid.min", Value::from("1")),
            ("txid.min", Value::from("2")),
        ],
    ] {
        assert!(!keys_unique(&repeated), "{repeated:?}");
    }
}

/// A group's keys (`txid.min`) are slog's text spelling; the JSON handler nests them.
#[test]
fn json_nests_a_group_and_closes_it_before_the_next_key() {
    assert_eq!(
        json_line(
            "t",
            LogLevel::Info,
            "m",
            &[
                ("a", 1_u64.into()),
                ("g.x", "1".into()),
                ("g.y", "2".into()),
                ("b", 3_u64.into()),
                ("h.z", true.into()),
            ],
        ),
        "{\"time\":\"t\",\"level\":\"INFO\",\"msg\":\"m\",\"a\":1,\"g\":{\"x\":\"1\",\"y\":\"2\"},\"b\":3,\"h\":{\"z\":true}}\n"
    );
}
/// The boot lines keep this daemon's wording: Go has no line at these events (its reasons for a
/// snapshot, "wal truncated by another process" and "wal header salt reset, snapshotting", ride on
/// a debug "sync" line), so a script cannot be written against them; docs/differences-from-go.md
/// lists the pair.
#[test]
fn the_boot_lines_keep_their_wording() {
    let run = |event: EngineEvent| {
        let out = Captured::default();
        let log = Arc::new(Logger::to(
            LogLevel::Info,
            LogFormat::Text,
            Arc::new(At),
            Box::new(out.clone()),
        ));
        DbEvents::new(Arc::clone(&log), Path::new("/data/app.db")).event(&Event::Engine(event));
        String::from_utf8(out.0.lock().unwrap().clone()).unwrap()
    };
    assert_eq!(
        run(EngineEvent::Booted { cause: None }),
        "time=1970-01-01T00:00:00.000Z level=INFO msg=\"replica position recovered\" db=app.db\n"
    );
    assert_eq!(
        run(EngineEvent::Booted {
            cause: Some(SnapshotCause::FirstSync)
        }),
        "time=1970-01-01T00:00:00.000Z level=INFO msg=\"replica position recovered; snapshot required\" db=app.db cause=FirstSync\n"
    );
}

#[test]
fn an_untested_sqlite_build_warns_with_version_and_source_id() {
    let out = Captured::default();
    let log = Arc::new(Logger::to(
        LogLevel::Warn,
        LogFormat::Text,
        Arc::new(At),
        Box::new(out.clone()),
    ));
    DbEvents::new(Arc::clone(&log), Path::new("/data/app.db")).event(&Event::UntestedSqliteBuild {
        version: "3.55.0".to_owned(),
        source_id: "2027-01-15 00:00:00 future".to_owned(),
    });
    let line = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert!(line.contains("level=WARN"), "{line}");
    assert!(line.contains("version=3.55.0"), "{line}");
    assert!(
        line.contains("source_id=\"2027-01-15 00:00:00 future\""),
        "{line}"
    );
}
