# Running lsr

`lsr` is the binary: a sidecar that replicates one or more SQLite databases, plus the commands to restore and inspect a replica. It takes Go Litestream's `litestream.yml` and Go's `replicate` and `restore` arguments. The [README](../README.md) has the shortest working example; this page has the rest.

Build it with `cargo build --release -p lsr-cli --bin lsr`; the binary is `target/release/lsr`. `lsr --help` lists the commands.

## Where to run it

Put the database, its WAL and the working folder (`.<name>-litestream` beside the database, or the config's `meta-path`) on a local disk. `lsr`'s safety depends on SQLite's file locks and its shared-memory index. On network filesystems (NFS, Amazon EFS, SMB) and some container shared folders (Docker Desktop on macOS or Windows) those may not work between processes. `lsr` does not test for this, because such a filesystem can pass any check one process makes. It refuses to start only when it cannot lock its own working folder ([decisions/D404.md](decisions/D404.md)).

## Commands

| Command | What it does |
|---|---|
| `lsr replicate` | Replicates every database in the config, or one database to one replica URL, until a signal |
| `lsr restore` | Rebuilds a database from a replica |
| `lsr verify` | Checks a replica for damage and gaps without restoring |
| `lsr trust-local` | Tells a stopped replicator that the local database is the right one |
| `lsr config check` | Reads a config as a start would and prints every refusal and warning; the file is an argument or `-config` |
| `lsr version` | Prints Go's version line: the commit it was built from as `(development build <commit>)`, or the `LSR_VERSION` the build set |
| `lsr databases`, `lsr ltx`, `lsr wal` | Go's listing commands: the config's databases, and a replica's files with sizes and times |

Flags go after the command: `lsr -config f replicate` is a usage error. As in Go, the flags of `replicate` and `restore` come before the database path and the replica URL.

## The config file

`lsr replicate` reads `-config <file>`, else `$LITESTREAM_CONFIG`, else `/etc/litestream.yml`. `${VAR}` in the file is expanded from the environment unless `-no-expand-env` is given.

```yaml
addr: "127.0.0.1:9090"
dbs:
  - path: /data/app.db
    replica:
      url: s3://my-bucket/app
      endpoint: https://fly.storage.tigris.dev
litestream-rs:
  if-replication-stops: hold-start
```

- `url` is `s3://<bucket>/<path>` or `file:///<dir>`. For the top of a bucket write `s3://bucket/` with the slash; `s3://bucket` without it is refused.
- `endpoint` names the service for anything but AWS S3. Without it the endpoint is AWS S3 in `region`. With no `region` (replica, URL or top level), it is `AWS_REGION`, `AWS_DEFAULT_REGION`, then the AWS profile's `region`, as in Go, else `us-east-1`; a replica with an `endpoint` always signs for `us-east-1` ([decisions/D655.md](decisions/D655.md)). If S3 says the bucket is in another region, the error names it: set `region`.
- The file is read strictly: an unknown key, a key set twice, or a feature that is not built is refused at load with the key and line. Run `lsr config check <file>` (or `lsr config check -config <file>`) before a deploy.
- Settings Go does not have live under `litestream-rs`. Go v0.5.19 and later warns of that section once at each start ("configuration contains unrecognized or duplicate key") and ignores it, so one file starts either program.
- `part-size` and `concurrency` on the replica set the multipart part size and how many parts are sent at once. They also bound memory ([below](#part-size-and-memory)).
- `snapshot-read-limit` in `litestream-rs` paces every read of the whole database file, for an application that slows down while a large database is copied ([below](#pacing-whole-database-reads)).

[config-keys.md](config-keys.md) lists every key and what it sets.

### Part size and memory

`part-size` sets the multipart part size (`64MB`, for example): 5 MiB by default, 16 MiB on Tigris. `concurrency` sets how many parts are on the wire at once. They are sent on up to `concurrency` threads of the store's own while the replicator goes on reading the next part ([decisions/D233.md](decisions/D233.md)).

- **Raise `part-size` for a very large database.** One object holds at most 10,000 parts, so raise it when the database's compressed copy could pass 10,000 parts.
- **The upload of a staged file holds no part.** Each part is read from the staged file again as it is sent and checked against the first read, so the upload holds under a megabyte for each request in flight, whatever the part size ([decisions/D222.md](decisions/D222.md)).
- **A compaction or a level-9 snapshot holds whole parts.** It is written with no file behind it, so it holds the parts in flight plus the one it is filling: `part-size x (concurrency + 1)`, as Go's uploader does. That is 30 MiB at the defaults and about 1.1 GB at 100 MB parts with `concurrency: 10`, for each database doing so at the same time.
- **A merge from S3 holds read buffers for each input.** A compaction above level 1 reads each input through one held GET, as Go does. Besides the 16 MiB its read windows share, each input holds up to 920 KiB of the HTTP client's read buffers when the endpoint is plain HTTP (hyper keeps two 408 KiB buffers per connection and reqwest has no setting for them): 50 MiB for 32 inputs and 136 MiB for the most one merge takes, 128, at the worst, and 78 to 82 MiB measured at 128. Over TLS the buffers should be smaller; that is not measured ([decisions/D705.md](decisions/D705.md)).
- **Nothing caps that memory but the two settings.** `part-size` is honoured whatever its size, so lower either setting when the product is too much. `lsr` logs the product once for each S3 replica at start ([decisions/D309.md](decisions/D309.md)).

### Pacing whole-database reads

`snapshot-read-limit` (in `litestream-rs`, off by default) is a byte rate a second, written with the sizes `part-size` takes, such as `30MB`. It paces every read of the whole database file: the first copy of a database to an empty replica, a level-9 snapshot, and the scheduled verify's read of the live database. Go has no such setting.

It is for an application that shares its page cache and disk with the replicator and slows down while a copy of a large database runs.

- **What it costs.** Under a limit the copy takes about twice the database's size divided by the limit (it reads every page twice). It holds its read transaction for that long, so the WAL grows by the application's write rate over that time, and the replica gets nothing newer than the copy's start until the copy ends.
- **What was measured.** On an 8 GiB database with 10 commits a second, a limit of 1/16 of the disk's copy rate cut the application's read p99 by 86% and made the copy 9 times longer (WAL growth 32 MiB instead of 2 MiB). A limit of 1/4 cut it by 60% for a copy 2.7 times longer ([decisions/D311.md](decisions/D311.md)).
- **Where to start.** At about a quarter of the disk's sequential read speed (`dd if=app.db of=/dev/null bs=1M` on a cold cache). Lower it while the application's latency during a copy is still too high.
- **What it does not do.** Reads made while the replicator holds the application's writes (the first start's check of the database against the replica) are never paced. The limit also does not help when the application's hot pages nearly fill free memory: pacing lowers how fast the copy evicts them, not how much it reads.

## Credentials

`lsr` looks for S3 keys in this order, as Go's AWS SDK does:

1. `access-key-id` and `secret-access-key` in the config.
2. `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with `AWS_SESSION_TOKEN` if set. `LITESTREAM_ACCESS_KEY_ID` and `LITESTREAM_SECRET_ACCESS_KEY` stand in when the `AWS_` names are unset.
3. A web identity token (`AWS_WEB_IDENTITY_TOKEN_FILE` with `AWS_ROLE_ARN`).
4. The profile `AWS_PROFILE` names in the shared files (`~/.aws/credentials`, `~/.aws/config`).
5. Container credentials, then the EC2 instance metadata service.

Temporary credentials are fetched again before they expire. A profile that needs an assumed role, IAM Identity Center or a login session is refused by name: those are not built ([#176](https://github.com/emschwartz/litestream-rs/issues/176)).

On AWS the keys need the policy in Litestream's S3 guide. Two more actions are optional: `s3:ListBucketMultipartUploads` on the bucket and `s3:AbortMultipartUpload` on its objects. With them `lsr` lists and aborts unfinished multipart uploads at every start, which Go never does. Without them that clean-up is skipped with one warning and nothing else fails ([s3-permissions.md](s3-permissions.md)).

## Running an application under -exec

```sh
lsr replicate -config litestream.yml -exec "myapp --port 8080"
```

`lsr` starts the command once every database is ready, forwards signals to it, and exits when it exits, after a final sync. Under `-exec` the default `if-replication-stops` is `hold-start`, so the command is not started when a replicator stops at start or the store refuses its credentials. Add `-restore-if-db-not-exists` to restore a missing database from the replica first; every database is restored before any replicates, with no backup yet one starts normally, and when a restore fails the command is not started and `lsr` exits 1.

`-exec` is not required: other processes can write to the database while `lsr` runs beside them. Without `-exec`, an unset `if-replication-stops` defaults to `report` so a sidecar restart cannot lock out a live application's writes ([decisions/D744.md](decisions/D744.md)). Set `if-replication-stops: hold-start` explicitly to hold writes in that mode too, where "held" means a write fails with SQLite's "database is locked" ([how-it-works.md](how-it-works.md)).

## Stopping, and `-once`

SIGINT or SIGTERM stops `lsr`. Every database syncs and uploads what is committed, all at once, for up to `shutdown-sync-timeout` (30 seconds by default).

- The whole shutdown gets the longer of `shutdown-timeout` (30 seconds by default) and `shutdown-sync-timeout`. Under `-exec` the signal goes to the command first and its stop comes out of the same time, so set `shutdown-timeout` above what your application takes to stop.
- A second signal kills the command and gives up on the uploads.
- A stop uploads what was committed when it began. Commits made while it uploads wait for the next start.
- A signal while a database is still being restored at start cancels the restore, removes what it made, and ends the run with exit 1, before anything replicates.
- `shutdown-sync-timeout: 0` makes the final sync one try instead of a time: it gives up once a database is degraded, which is after eight failures in a row, or at once for a failure that waiting will not fix.
- SIGHUP is not caught, as in Go. It ends the process with no final sync, unless it is ignored (`nohup`).

`-once` replicates what is there and exits. It has no deadline, so the first upload of a large database takes as long as it takes. Each database gives up once it is degraded, and the exit code is 1 if any did or if a database does not exist. A signal starts the shutdown above.

How long that takes against a store that does not work, at the default `sync-interval`:

- A store that fails requests at once: about two minutes. The waits double from `sync-interval`, each at most five minutes, so a long interval makes it at most 35 minutes of waiting.
- A store that throttles and names a wait: at most 35 minutes of waiting, as no wait is longer than five.
- A store that stops answering: about ten minutes, as a request ends after 60 seconds without progress. A large file sent in parts can take about an hour, as each part is tried eight times too.
- A file replica on a hung mount: until a signal.

A run also does not end while the application writes WAL faster than `lsr` can read it (64 MiB to a step).

## Restore

```sh
lsr restore -o restored.db s3://my-bucket/app
lsr restore -config litestream.yml /data/app.db
lsr restore --replica s3://my-bucket/app --endpoint https://fly.storage.tigris.dev --output restored.db
```

The first form is Go's and reads a bare URL as AWS S3. The second restores the replica the config names for that database. The third takes the endpoint on the command line; `--endpoint` has no effect on a bare URL, so use `--replica` or a config for anything but AWS S3.

- A restore never overwrites a database by default. An existing output is an error unless `-force` is given, and then the old file stays until the new one is complete and checked. With `-if-db-not-exists`, an existing output is exit 0 with nothing written.
- `-if-replica-exists` exits 0 without writing when the replica holds no files. A replica that has files and cannot meet the request is still an error.
- `-txid <16 hex digits>` restores the state right after that transaction. `-timestamp <RFC 3339>` restores the newest state created before that instant. An instant inside a merged file is refused unless `--allow-earlier` is given.
- `--integrity-check quick` or `full` runs SQLite's check on the result before it is put in place. The default is `none`, as Go's. We recommend `quick` for any restore you mean to run the application on: file checksums cannot tell when pages from two writers were mixed, and `quick` catches the broken b-trees that result ([#346](https://github.com/emschwartz/litestream-rs/issues/346)). `full` adds index-against-table checks. Neither detects a restore that returned an older valid state. Measured on a warm database, `quick` costs about 5.8 s per GB and `full` 12.6 s per GB, against about 10 s per GB to restore from Tigris, so `quick` adds roughly 60%. `-restore-if-db-not-exists` on `replicate` runs no check ([decisions/D323.md](decisions/D323.md)).
- A restore of a database the config names records, in that database's working folder, that it came from the replica, so a replicator started on it afterwards does not stop with `other_writer`. A restore to any other path leaves only the database, as Go's does ([decisions/D215.md](decisions/D215.md)).

`lsr verify --replica <url or dir>` reads and checks every file and reports what is restorable. `lsr ltx -level all <replica URL or database path>` lists them, as Go's `litestream ltx` does; a directory replica is `file:///its/absolute/path`.

## Log lines

Logs go to standard output, as Go's do, in Go's `slog` text format, `time=... level=... msg=...`. Set `logging.stderr: true` in the config to send them to standard error instead. The lines worth knowing:

| Line | Meaning |
|---|---|
| `writes blocked` with `held_by=booting` | Normal at start: writes are held until the start is judged |
| `writes allowed` | The hold is over |
| `replica position recovered` | Continuing from the WAL, with no snapshot |
| `replica position recovered; snapshot required` with `cause=` | A snapshot follows. `FirstSync` is a new replica; other causes say what broke continuity |
| `retrying` with `error=` and `retry_at=` | A fault that is being retried, for example `StoreTransient` while the store is unreachable |
| `replication degraded` with `task=` and `cause=` | A failure that persists. That task waits and retries. When the bucket itself is refused, `error=` says why and what to do |
| `maintenance could not merge a replica file; it does not follow the file before it` with `key=` and `why=` | A late upload put an old file back. Uploads go on, but merges and some restores are refused. The next level-9 snapshot makes the latest restore work again. If merges are still refused after that snapshot, restart `lsr`. If they are refused after another snapshot too, delete the two files the line names from the bucket and restart `lsr`. See [limitations.md](limitations.md) |
| `writes blocked` with `held_by=refused_at_start` | The store refused a request the start needs (credentials, or a permission such as listing the bucket). Writes stay held until it accepts |
| `replicate refused: the replica holds transactions up to ...`, then `replication stopped` with `cause=OtherWriter` | The bucket holds files this database cannot account for. See "When it stops" |
| `database drained` with `txid=` | At shutdown, everything committed reached the replica |
| `database not drained, the replica lacks every commit after last_replicated_txid` | Shutdown ran out of time (`shutdown-sync-timeout`, 30 seconds by default), or `-once` or a zero timeout gave up at a failure, with changes not uploaded. A restore lacks every commit after `last_replicated_txid` (`none`: no transaction of this database was confirmed on the replica) until the next start uploads them; `unsynced_wal_bytes` and `staged_not_uploaded` say how much, counted high, or `unknown` when it was not or could not be counted |
| `litestream shut down` with `clean=true` or `false` | The last line |

## Exit codes

Go's commands (`replicate`, `restore`, `databases`, `ltx`, `wal`) exit as Go does, so a script written for Go sees the same codes:

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | Any failure. Under `-exec` that includes a child that failed, whatever its own code; the child's code is in the log |
| 4 | `replicate -exec` only: replication stopped, so the application was stopped or never started |

`lsr`'s own commands (`verify`, `trust-local`, `config check`) use a code per kind of failure:

| Code | Meaning |
|---|---|
| 0 | Success. For `verify`: nothing worse than a note |
| 1 | `verify` found a degraded replica |
| 2 | `verify` found the replica unrestorable, or a config was refused |
| 3 | A store or I/O failure |
| 64 | Usage error |

## Health and metrics

Set `addr` in the config and `lsr replicate` serves two paths on exactly that address:

- `/healthz`: JSON with `status`, the list `down`, and for each database its `state`, `stop_cause`, `degraded` tasks with their causes, `synced_txid`, `replicated_txid`, `unreplicated_since` and `held_by`. It answers 200 while every database is booting, running, or degraded and retrying. It answers 503 once a database has stopped, failed to start, or is holding the application.
- `/metrics`: Prometheus text. Go's `litestream_*` series that the engine can count, and `lsr_*` series, among them `lsr_unreplicated_age_seconds`, `lsr_replicated_txid`, `lsr_db_state` and `lsr_snapshots_total` by cause.

Alert on `lsr_unreplicated_age_seconds`, not on `/healthz` alone: a store that is unreachable keeps `/healthz` at 200 while `lsr` retries. The gauge climbs for the length of each whole-database copy ([limitations.md](limitations.md)), so set the threshold above that. Do not wire `/healthz` to a supervisor that restarts on 503: a restart forgets the degraded state and repeats the start.

## When it stops

A replicator that finds files in the bucket this database cannot account for stops with `other_writer` and, under `hold-start`, holds the application. The cause is one of three: another replicator writing to the same path, an empty or wrong database on this host, or a disk put back from an older copy (told apart by the replicator's counter, with one short exception in [limitations](limitations.md)). Choose one:

```sh
lsr trust-local /data/app.db --replica s3://my-bucket/app
lsr restore -force -o /data/app.db s3://my-bucket/app
```

The first says this database is the right one, and the next start takes a snapshot above the bucket's files. The second says the bucket is right, and replaces the database with it. Then start `lsr replicate` again.

## Moving from Go Litestream, and back

Run one replicator per bucket path: `lsr` cannot guarantee a correct replica or restore when a second writer, `lsr` or Go, runs on the same path at the same time, and keeping that from happening is the operator's job, as it is with Go ([decisions/D588.md](decisions/D588.md)). The other-writer stop catches many such overlaps but not all. In particular, never let Go and `lsr` run on one bucket path at the same moment, not even for the seconds of a rolling deploy: restores can then come back wrong with no error ([#346](https://github.com/emschwartz/litestream-rs/issues/346)). Nothing enforces it, because the working folder's lock does not exclude Go, and an application that embeds the library while a Go sidecar still runs is the same overlap. To swap them: stop the one that is running, confirm its process has exited, then start the other. Going back to Go also needs the application stopped ([below](#going-back-to-go)).

With Go stopped, `lsr` reads the same config and the same working folder (`.<name>-litestream` beside the database) and continues from Go's files, with no snapshot when the WAL is intact. Before the swap, run `lsr config check` (it refuses settings for features `lsr` lacks), add the two optional permissions above if the keys can have them, and keep free disk about the size of the database beside it: a start that cannot continue from the WAL stages a compressed copy there first.

### Going back to Go

Go back only with the application stopped across the swap: stop the application, stop `lsr`, confirm it has exited, start Go v0.5.16 or later, and only then start the application.

The reason is that, with the application running, Go can lose commits and report nothing. When the application restarts the WAL while no replicator runs (a checkpoint that completes, then a write, which SQLite's automatic checkpoint does on its own), Go continues from the start of the new WAL without a snapshot. The changes it had not copied from the old WAL never reach the replica. A restore, by Go or by `lsr`, then returns a database with later rows present and earlier ones missing, exits 0, and passes `integrity_check`.

This is a defect in Go, reported as [upstream#1540](https://github.com/benbjohnson/litestream/issues/1540) and still open on 2026-12-03, with two proposed fixes not merged. We reproduced it on v0.5.18, v0.5.19 and upstream main at 0f67d7c ([#542](https://github.com/emschwartz/litestream-rs/issues/542)). It is not limited to the swap: Go started after `lsr` was killed, or after a stop of its own during which the application wrote, resumes the same way. `lsr` takes a snapshot in that case.

If anything other than `lsr` or Go ever deleted objects under the replica prefix, then after stopping `lsr` and before starting Go, run `lsr replicate -once -force-snapshot`; go on only if it exits 0. Go can delete the last copy of a range that is missing from level 1, and the snapshot keeps the latest state restorable ([limitations.md](limitations.md)).

### When the application runs under Go's -exec

Go stops its `-exec` child on shutdown, so the application's last connection closes. SQLite then checkpoints and deletes the WAL. `lsr`'s first start finds no WAL to continue from, so it stages a whole-database copy and takes a first snapshot. Two costs follow:

- Staging needs about twice the database's size in free disk beside it.
- New commits do not reach the replica until the copy is uploaded. On a real provider a 24 GiB database took about 4 minutes; scale by size. The application keeps running and its writes are kept in the WAL meanwhile.

To avoid the copy, stop the application first, outside Go, and only then stop Go. The WAL survives, and `lsr` continues from Go's position with no copy and no snapshot. This means the application cannot be Go's `-exec` child at that moment, so it is a choice made before the swap.

`lsr`'s own restarts do not repeat the cost: it keeps the WAL when its connection is the last to close, so the next start continues from it. The choice to accept the gap is recorded in [decisions/D291.md](decisions/D291.md).
