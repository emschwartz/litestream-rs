# Config keys for library users

Generated from `crates/config/src/keys.rs` by `crates/config/src/keys/table.rs`; `LSR_CONFIG_KEYS_WRITE=1 cargo nextest run -p lsr-config -E 'test(=keys::table::the_key_table_is_fresh)'` rewrites it, and the test fails when it is stale.

`lsr_config::load_plan` reads a `litestream.yml` and returns a `Plan`: per database a `lsr_replica::Config`, a `ReplicaPlan` (open it with `lsr_config::open_store`), and the restore-if-missing setting. The tables say what each key sets in it. "Daemon only" keys are read by `lsr replicate` and are not in a plan.

`busy-timeout` has no effect, for a reason worth stating. In Go it is how long Go's own SQLite connections wait on a lock. litestream-rs's connections run with a busy timeout of zero. A checkpoint that finds the write lock busy is skipped and asked for again within a second (`docs/decisions/D225.md`). A TRUNCATE waits for readers up to one second, as Go's does with the default `busy-timeout`, whatever this key says; one that a reader still blocks reports busy and leaves the WAL as it was (`docs/decisions/D565.md`).

## Top level

| Key | What it does |
| --- | --- |
| `addr` | Daemon only: the address of `/metrics` and `/healthz`. No field in a plan. |
| `socket` | Not supported: the control socket. Accepted at any value: it matters only beside a setting that is itself refused. |
| `levels` | `Config.maintenance`: the compaction levels, level 1 first. |
| `snapshot` | A section; its keys are below. |
| `validation` | A section; its keys are below. |
| `l0-retention` | `Config.maintenance`: how long a covered level 0 file is kept before it is deleted; 0 keeps every one. |
| `l0-retention-check-interval` | `Config.maintenance`: how often the level 0 retention pass runs (whole milliseconds, above 0). Unset, it runs every 120 s (up to 240 s while a compaction job waits), not Go's 15 s (docs/decisions/D193.md); set, exactly at the value. |
| `verify-compaction` | Not supported: compaction verification. Accepted only when `false` or empty. |
| `retention` | A section; its keys are below. |
| `heartbeat-url` | Not supported: heartbeats. Accepted only when empty. |
| `heartbeat-interval` | Not supported: heartbeats. Accepted at any value: it matters only beside a setting that is itself refused. |
| `dbs` | One entry of `Plan::dbs` per database; a `dir` entry gives one for each database it finds. |
| `exec` | Daemon only: the command the daemon runs and supervises. No field in a plan. |
| `logging` | A section; its keys are below. |
| `mcp-addr` | Not supported: the MCP server. Accepted only when empty. |
| `shutdown-sync-timeout` | `Config.shutdown_grace` of every database, and `Plan::shutdown_sync_timeout`. |
| `shutdown-sync-interval` | No effect: litestream-rs's final sync retries on its own schedule. |
| `shutdown-timeout` | No effect: litestream-rs bounds shutdown by shutdown-sync-timeout alone. |
| `part-size` | No effect: Go does not copy a top-level part-size into replicas. |
| `litestream-rs` | A section; its keys are below. A config shared with Go may carry it: Go reads the file leniently, warns once per start ("configuration contains unrecognized or duplicate key") and ignores the section, so the same file starts either program. |

## Replica settings (at the top level as the default for every replica, or inside a replica)

| Key | What it does |
| --- | --- |
| `sync-interval` | `Config.retry_interval`: the first wait after a failed upload. |
| `validation-interval` | No effect: Go parses it and never reads it; the scheduled verify's interval is validation.interval. |
| `max-sync-ltx-files` | `Config.sync_limits.files_per_upload`; 0 or less means every staged file. |
| `auto-recover` | Not supported: auto-recover. Accepted only when `false` or empty. |
| `access-key-id` | The store: `Credentials::FromConfig`, with `secret-access-key`. Without both, the AWS environment variables and shared files. |
| `secret-access-key` | The store: see `access-key-id`. |
| `region` | The store: the `S3Config` region. |
| `bucket` | The store: the `S3Config` bucket. |
| `endpoint` | The store: the `S3Config` endpoint. |
| `force-path-style` | The store: path-style or virtual-host-style addressing. |
| `sign-payload` | No effect: litestream-rs's S3 client signs requests one fixed way. |
| `sign-accept-encoding` | No effect: litestream-rs's S3 client signs requests one fixed way. |
| `require-content-md5` | No effect: litestream-rs checks every upload by its signed SHA-256. |
| `put-object-content-md5` | No effect: litestream-rs checks every upload by its signed SHA-256. |
| `skip-verify` | No effect: litestream-rs always verifies TLS certificates. |
| `ca-file` | The store: `S3Config::ca_file`, a PEM file whose certificates the replica's S3 client trusts besides the system's roots (the credential sources' client does not). `~` is expanded; a file that cannot be read or holds no certificate refuses the config at load. |
| `storage-class` | Not supported: an S3 storage class. Accepted only when empty. |
| `part-size` | The store: the `S3Config` multipart part size. |
| `concurrency` | The store: how many multipart parts are in flight. |
| `sse-customer-algorithm` | Not supported: server-side encryption. Accepted only when empty. |
| `sse-customer-key` | Not supported: server-side encryption. Accepted only when empty. |
| `sse-customer-key-path` | Not supported: server-side encryption. Accepted only when empty. |
| `sse-kms-key-id` | Not supported: server-side encryption. Accepted only when empty. |
| `account-name` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `account-key` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `sas-token` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `host` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `user` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `password` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `key-path` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `concurrent-writes` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `host-key` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `webdav-url` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `webdav-username` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `webdav-password` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `jwt` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `seed` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `creds` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `nkey` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `username` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `token` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `tls` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `root-cas` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `client-cert` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `client-key` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `max-reconnects` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `reconnect-wait` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `timeout` | Not supported: a replica backend other than s3 and file. Accepted at any value: it matters only beside a setting that is itself refused. |
| `age` | Not supported: age encryption. Accepted at any value: it matters only beside a setting that is itself refused. |

## `snapshot` (top level, or inside a `dbs` entry)

| Key | What it does |
| --- | --- |
| `interval` | `Config.maintenance`: how often a snapshot is written. A value inside a `dbs` entry is promoted to the one setting; every entry that sets it must agree. |
| `retention` | `Config.maintenance`: how long snapshots are kept. A value inside a `dbs` entry is promoted, as for `interval`. |

## `retention`

| Key | What it does |
| --- | --- |
| `enabled` | `Config.maintenance`: `true` deletes old files from the replica, `false` keeps every file. |

## `socket`

| Key | What it does |
| --- | --- |
| `enabled` | Not supported: the control socket. Accepted only when `false` or empty. |
| `path` | Not supported: the control socket. Accepted at any value: it matters only beside a setting that is itself refused. |
| `permissions` | Not supported: the control socket. Accepted at any value: it matters only beside a setting that is itself refused. |

## `validation`

| Key | What it does |
| --- | --- |
| `interval` | `Config.verify_interval`: how often the scheduled verify runs; 0 or less never. |

## `logging`

| Key | What it does |
| --- | --- |
| `level` | Daemon only; no field in a plan. |
| `type` | Daemon only; no field in a plan. |
| `stderr` | Daemon only; no field in a plan. |
| `source` | No effect: litestream-rs's log lines carry no source location. |

## `levels` entries

| Key | What it does |
| --- | --- |
| `interval` | `Config.maintenance`: one level's interval. |

## `dbs` entries

| Key | What it does |
| --- | --- |
| `path` | `DbPlan::path`: one database. |
| `dir` | `DbPlan::path` of each database found in the directory. |
| `pattern` | Which files in `dir` are databases. |
| `recursive` | Whether `dir` is searched in subdirectories. |
| `watch` | Not supported: watching a directory for new databases. Accepted only when `false` or empty. |
| `snapshot` | `Config.maintenance`: promoted to the top-level `snapshot`; see there. |
| `meta-path` | `Config.meta_dir` of a `path` entry; the default is `.<name>-litestream` beside the database. |
| `meta-dir` | `Config.meta_dir` of each database a `dir` entry finds. |
| `monitor-interval` | `Config.poll_interval`: how often the WAL is polled, and how often a missing database file is looked for by the daemon. |
| `checkpoint-interval` | `Config.checkpoint.interval`: how often a PASSIVE checkpoint runs on a quiet WAL; 0 never. |
| `busy-timeout` | No effect: litestream-rs's connections run with busy timeout zero. |
| `min-checkpoint-page-count` | `Config.checkpoint.min_pages`: WAL pages that trigger a PASSIVE checkpoint. |
| `truncate-page-n` | `Config.checkpoint.truncate_pages`: WAL pages that trigger a TRUNCATE checkpoint (Go's default, 121359, when unset or 0); less than 0 never truncates. A TRUNCATE that empties the WAL is followed with no copy of the database, unless nothing proves it swallowed no commit (docs/decisions/D263.md). |
| `max-sync-wal-bytes` | `Config.sync_limits.wal_bytes_per_step`; 0 or less means no cap. |
| `restore-if-db-not-exists` | `DbPlan::restore_if_missing`: only on a `path` entry. The caller restores; see `restore_if_missing` in `lsr-replica`. |
| `replica` | `DbPlan::replica`: where the database replicates to. |
| `replicas` | `DbPlan::replica`: a list of exactly one replica. |

## `dbs[].replica` (or an entry of `replicas`)

| Key | What it does |
| --- | --- |
| `type` | `DbPlan::replica`: `s3` or `file`. |
| `name` | No effect: replica names were for v0.3's multiple replicas. |
| `path` | `DbPlan::replica`: the directory of a `file` replica, or the prefix of an `s3` one. |
| `url` | `DbPlan::replica`: the whole replica as a URL (`s3://` or `file://`). |

## `age`

| Key | What it does |
| --- | --- |
| `identities` | Not supported: age encryption. Accepted only as an empty list. |
| `recipients` | Not supported: age encryption. Accepted only as an empty list. |

## `litestream-rs` (read only by litestream-rs; Go warns of it once and ignores it)

| Key | What it does |
| --- | --- |
| `app-autocheckpoint` | `Config.app_autocheckpoint`: the `wal_autocheckpoint` the application's connections run, in frames (`0` or `off` for none; SQLite's 1000 when unset). It decides nothing: health uses it to tell when the application's own checkpoints cannot run. |
| `responses` | A section; its keys are below. |
| `if-replication-stops` | `Config.if_replication_stops`: what a stopped or stuck replicator does to the application: `report`, `hold-start` (the default) or `stop-app` (docs/running.md). |
| `max-unreplicated-age` | `Config.max_unreplicated_age`: how long a commit may wait for the replica before `stop-app` holds the application; 10 minutes by default, at least 5. |
| `snapshot-read-limit` | `Config.snapshot_read_limit`: the most bytes a second read from the database file for a whole-database read (the first copy, a level-9 snapshot, the scheduled verify); unset, as fast as the disk allows (docs/running.md). |

## `litestream-rs.responses`

| Key | What it does |
| --- | --- |
| `credentials` | `Config.responses.credentials`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `permission-denied` | `Config.responses.permission_denied`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `clock-skew` | `Config.responses.clock_skew`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `bucket-missing` | `Config.responses.bucket_missing`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `tls` | `Config.responses.tls`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `store-refused` | `Config.responses.store_refused`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `remote-corrupt` | `Config.responses.remote_corrupt`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `remote-regressed` | `Config.responses.remote_regressed`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `wal-corrupt` | `Config.responses.wal_corrupt`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `wal-truncated` | `Config.responses.wal_truncated`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `wal-unlinked` | `Config.responses.wal_unlinked`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `wal-sync-failed` | `Config.responses.wal_sync_failed`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `page-size-changed` | `Config.responses.page_size_changed`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `conditional-writes-unsupported` | `Config.responses.conditional_writes_unsupported`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `bug` | `Config.responses.bug`: what this failure does when it persists, `keep-trying` (the default) or `stop`. |
| `other-writer` | `Config.responses.other_writer`: what this failure does when it persists, `stop` (the default) or `continue-and-interleave-histories`. |
