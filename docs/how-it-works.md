# How litestream-rs works

One page on the mechanism. [go-terms.md](go-terms.md) maps the words used here to Go Litestream's, LTX's and SQLite's. [BEHAVIOR.md](BEHAVIOR.md) is the case-by-case account.

```text
 application ──commits──▶ app.db-wal ◀──read lock── replicator (engine thread)
                                                         │ every second: sync the WAL, read new commits
                                                         ▼
                              .app.db-litestream/ltx/0/   staged LTX files
                                                         │ upload, create-only
                                                         ▼
 bucket/prefix/  0000/ ──merge──▶ 0001/ ──▶ 0002/ ──▶ 0003/        0009/ snapshots
```

## The WAL and the read lock

SQLite in WAL mode appends each commit to `app.db-wal` and later copies those pages into the database file (a checkpoint). Once a checkpoint has copied everything, the next writer starts the WAL again from the top, and the old frames are gone.

The replicator holds a read transaction on the database from before the application's first write. That read lock stops any checkpoint from restarting the WAL past frames the replicator has not read. The replicator then runs the checkpoints itself, each one only after it has read through the WAL and staged what it found: a PASSIVE checkpoint once the WAL holds 1,000 pages, or once a minute. A TRUNCATE checkpoint runs once the WAL holds 121,359 pages (`truncate-page-n`), as in Go. A reader that blocks the TRUNCATE makes it report busy and leave the WAL as it was, and the replicator asks again later.

It reads only up to the last commit SQLite's wal-index records, never to the end of the file, so frames left by a writer that stopped mid-commit are never replicated.

## LTX files and levels

Each batch of changes becomes one LTX file: a header, the changed pages (LZ4 compressed), a page index and a trailer with checksums. Its name is the range of transaction ids it covers, `<first>-<last>.ltx`, sixteen hex digits each. These are LTX transaction ids, which number the replicator's level-0 files in order from 1. They are not SQLite values.

Files live in levels, ten folders named `0000` to `0009` under the replica's path in a bucket (`ltx/0` to `ltx/9` in a directory replica):

| Level | Holds | Written |
|---|---|---|
| 0 | One file per sync: the commits since the last one | About once a second while the application writes |
| 1, 2, 3 | Merges of the level below | Every 30 seconds, 5 minutes and 1 hour by default |
| 4 to 8 | Further merge levels | Only when the config adds them |
| 9 | Snapshots: the whole database at one transaction | Every 24 hours by default, and when continuity is lost |

A merged file holds the newest copy of each page from its inputs, so a restore reads one hourly file instead of thousands of small ones.

## The sync loop

One engine thread per database drives every task, one unit of work at a time (with a companion I/O worker thread for store requests), in this order of priority:

1. **Sync.** Every second it reads the wal-index. If commits arrived, it syncs the WAL to disk, reads the new commits, and writes them as one level-0 file in the working folder (`.app.db-litestream` beside the database, [below](#the-working-folder)). Syncing first means that, on a disk that honours its syncs, the bucket never holds a commit a power loss could take from the database.
2. **Checkpoint**, when one is due, in the same step as a sync that reached the WAL's end.
3. **Upload** each staged file, 8 MiB a turn: a larger file is sent over several turns, with syncs and checkpoints in between, and appears on the replica only when it is whole. Every file is verified on the read that uploads it and sent with a checksum. Uploads are create-only where the store supports it, so a second writer's file is refused instead of overwritten.
4. **Maintenance**: merges, snapshots and deletes, planned from a listing of the bucket. A restarted process reading the same listing plans the same job.

A failure in one task does not stop the others. Each retry waits longer, up to 5 minutes, and a failure that persists becomes a named degraded state.

One long unit of work does stop the others. While the thread copies the whole database at level 0 (a first sync, or a start that cannot prove the WAL continues), nothing new is synced or uploaded. Snapshots and merges do not block this way: they are sent 8 MiB a turn like uploads, with syncs and uploads in between.

## Compaction, snapshots and retention

A level is merged when its window has passed and the level below holds files above it. One job merges at most 128 input files, taken as one unbroken run of transaction ids (128 is what its read budget holds at the smallest read size). A level-1 window of one file a second, up to two minutes long, is therefore still one merge, as in Go, whose merges have no limit. A longer backlog becomes several files in the level above. A merge never deletes its inputs, so a crash at any point leaves a replica that restores.

A snapshot is a level-9 file holding every page. One is taken on the schedule, and whenever the replicator cannot prove the WAL continues from what it last replicated: a first sync, a deleted or restarted WAL, a `VACUUM`, a database that went backwards. Each snapshot records its cause.

Deletes are a separate job. By default a level-0 file is deleted 5 minutes after a level-1 file covers it, and snapshots are kept for 24 hours. A file is deleted only when a higher level covers it and the remaining files still restore the newest state. While any task is degraded, the restore point the replica held when the trouble began is kept. A store without create-only writes is reported as degraded for as long as the process runs, and keeps none.

## Restore

A restore lists the replica and plans a chain: the newest snapshot at or below the target, then the files that continue from it without a hole, up to the target. The target is the newest state, a transaction id, or an instant. When a file later in the chain holds every page of the database (the copy taken when the WAL no longer continues the replica, or a merge of it), the restore starts from that file and skips the files before it.

The restore checks every file's checksum before it uses the result. It builds the database in a scratch file beside the target, syncs it, and only then puts it in place, so the target is always absent, as it was, or complete. If the chain has a hole the restore fails with `Gap`. It never returns a shorter history.

Two limits follow from merging. A transaction older than the level-0 retention can be restored only where a remaining file ends on it. An instant that falls inside a merged file is refused unless `--allow-earlier` asks for the newest state before it.

## The check at start

At start the replicator decides how to continue, from the working folder, the WAL and a listing of the bucket:

- The staged files and the WAL agree with the bucket: continue where it left off, with no snapshot.
- The WAL no longer matches (it was deleted, restarted or rewound): take a snapshot, with the cause named.
- The bucket holds files above anything this database can account for: stop with `other_writer`.

That last case is the one place it stops by default. Another replicator writing to the same path and an empty or wrong database look the same from here, and carrying on would make the wrong database the newest state. An operator chooses: `lsr trust-local` if the database is right, `lsr restore` if the bucket is.

A working folder that was lost is not a stop when the database can speak for itself. The replicator reads its own counter (`_litestream_seq`) from the database and from the bucket's newest state. The counter is raised by each checkpoint and nothing lowers it. A counter below the bucket's means an older copy of the database, and a database with no counter table is not the bucket's database: the start stops in both cases. Otherwise it takes a snapshot on top and warns (`ahead_of_replica`). A copy taken just after the bucket's last counter bump passes ([limitations](limitations.md)).

## What stops replication, and what blocking writes means

By default every failure that lasts is retried without end and reported as degraded: wrong credentials, a missing bucket, a store that is down, a full disk, a corrupt WAL. Only another writer stops it.

Separately, `if-replication-stops` decides what a stopped or stuck replicator does to the application:

| Value | At start | While running |
|---|---|---|
| `report` | Writes are never held. This is what Go does | Report only |
| `hold-start` (default) | Writes are held until the start is judged, and stay held if the start stops or the store refuses it (wrong credentials, a missing permission). Best effort: attempts that keep failing any other way for 15 seconds release them | Report only |

A commit that waits long for the replica holds nothing: health and metrics report it (`unreplicated_since`, `lsr_unreplicated_since_timestamp_seconds`, the degraded state). The older `stop-app` value, which held a running application, was removed ([decisions/D603.md](decisions/D603.md)).

"Held" means the replicator keeps SQLite's write lock, so every write, from any process, fails with "database is locked". Reads go on. Under `lsr replicate -exec` the application is also not started. A store that is down holds writes at start for 15 seconds of failed attempts and then releases them; a store that hangs holds them for the request deadline (60 seconds) as well ([decisions/D207.md](decisions/D207.md)). A refusal holds them for as long as the store refuses: they are released when it accepts, and when it starts failing another way the 15 seconds begin.

The hold at start ends once the replica is listed and the start is decided. A first snapshot, when one is needed, is taken after that, with writes allowed. With no working folder, deciding the start also reads the replicator counter (`_litestream_seq`) from the database and from at most four replica files of up to 4 MiB each (at most 16 MiB total).

## The working folder

Beside each database is a folder named `.<name>-litestream`, as with Go, holding the staged level-0 files under `ltx/0/`. The config keys, the command-line flags and the error messages call it the meta directory (`meta-path`, `--meta-dir`). Go and litestream-rs resume from each other's files there. Three files in it are litestream-rs's own, and Go neither reads nor removes them:

- `lsr-lock`: an exclusive lock held while a replicator runs, so two never stage into one folder. `lsr replicate` waits for it; the library refuses the second start. It excludes only on a local filesystem, and it does not exclude a Go process.
- `lsr-database`: the inode number of the database file the staged files were made from. A start over another file takes a snapshot of it, even when the `-wal` left beside it still continues the old one ([decisions/D788.md](decisions/D788.md)).
- `lsr-takeover`: one line saying this database may replicate above the bucket's files, through one transaction. `lsr trust-local` writes it, and so does a restore of a database a config names (`lsr restore`, and `restore-if-db-not-exists` at start), so a container that restores at start does not then stop. A restore to a path no config names, a backup or a copy, leaves only the database, as Go's does ([decisions/D215.md](decisions/D215.md)).

After each staged level-0 file, litestream-rs also rewrites `ltx/wal-checksum`, Go's record of the WAL position that file reaches and the WAL's checksum there. Go from v0.5.21 on (upstream commit 8d4bccd, in the pinned build) reads it at start and takes a snapshot when it is missing or names another position. litestream-rs writes it and does not read it ([decisions/D632.md](decisions/D632.md)).

Keep the folder on the same durable disk as the database. On a fresh folder the replicator falls back to the counter check above.

## Health and metrics

`Replicator::health()` returns a copy of the replicator's state: its phase, the degraded cause of each task, the last transaction synced and the last one replicated with their times, how long the oldest unreplicated commit has waited, whether writes are held and why, and counters. It takes one lock and does no I/O.

`lsr replicate` serves the same state when the config sets `addr`:

- `/healthz` returns JSON. It answers 200 while every database is running or degraded and still retrying, and 503 once one has stopped, failed to start, or tripped `if-replication-stops`.
- `/metrics` returns Prometheus text: Go's `litestream_*` series that the engine can count, plus `lsr_*` series. Alert on `lsr_unreplicated_age_seconds`, and on `lsr_replicated_txid` failing to advance while the application writes.

Degraded states and retry counts are not remembered across a restart, so a supervisor that restarts the process on a 503 hides them ([limitations.md](limitations.md)).