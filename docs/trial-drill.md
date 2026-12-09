# The trial drill

`scripts/trial_drill.py` is the rehearsal that must pass before lsr replaces the Go litestream binary on a database of tens of GB replicated to a real provider ([decisions/D218.md](decisions/D218.md)). It runs the default config once, end to end, and fails on any mismatch or any budget exceeded.

## The phases

Each phase prints a PASS or FAIL line with its numbers. `summary.json` and the logs are in the work directory.

1. **generate.** Builds two synthetic databases, and one config that both binaries read.
   - The databases: one of the requested size (half the rows incompressible, in runs, so pages are mostly one kind; the line says the ratio) and a small one of 4 to 64 MiB.
   - The config: Litestream's own defaults for the snapshot interval and retention, the level intervals, L0 retention and the sync interval. `part-size`, `concurrency`, `busy-timeout` and `truncate-page-n` stay unset unless a flag sets them. `--config-overlay FILE` merges a YAML fragment over it (top-level keys, `db:` into every database, `db.replica:` into every replica), so a shape under test is passed at run time.
   - The writer (`trial_drill.py load`, run as `-exec`): inserts, updates and deletes in a 50/40/10 mix at 40 transactions a second, with SQLite's autocheckpoint off, and keeps a ledger.
2. **go-first.** The pinned Go build (1da5cb2, upstream main after v0.5.19) replicates through its first snapshot under load, then stops. The drill proves the exit code and that no process of its group is left.
3. **takeover.** lsr starts on the same database, working folder, prefix and config. Measured: the time to the first upload, whether it snapshots and why, how long the writer waited for its lock and how long its commits took.
4. **lsr-load.** lsr runs until four things have happened: compaction reaches level 3, a scheduled snapshot completes after the kills, a retention pass deletes something, and `--min-run` minutes have passed.
   - Three kills, each a kill -9 of the whole process group, each followed by a restart, catch-up and a restore of the small database judged by the ledger:
     - During a large upload. On the local MinIO the loopback proxy lets two parts of the burst's file through and holds the third, so the upload is open with parts landed however fast the link is. After the restart the bucket must list no open upload and the proxy must have seen the abort. Against a provider the drill polls the bucket's listing for an upload, which a fast link can outrun.
     - During a compaction (seen as a GET burst, since lsr reads inputs only to compact).
     - During a snapshot (staged, or its upload in flight).
   - Sampled once a second into `samples.jsonl`: resident memory, CPU, staging and WAL sizes, the unreplicated age, bytes sent and requests by kind.
5. **restore.** lsr stops. Both binaries restore the newest state, one transaction id and one instant. Each restore is judged against the ledger and the two are compared page for page. `integrity_check` runs on lsr's restore.
6. **rollback.** Go starts on the same state, continues under load (the line says whether it snapshotted) and stops. The restores repeat, and the transaction id must restore to the same pages as in phase 5.
7. **summary.** The table, `summary.json`, and the removal of the run prefix, listed empty afterwards.

**The ledger.** Each transaction also writes `drill_state(seq, ts_ms, xor)`, the XOR of a 64-bit digest of every row. The writer appends "I seq ts xor" before COMMIT and "A seq ts" after. A restored database is judged four ways: its XOR is computed again, its (seq, xor) must be in the ledger, its instant must be within the bound, and the newest restore must equal the live pages.

## Run it

- `just trial-drill <gib> [options]`: local MinIO (Docker), default intervals. `just trial-drill-small` is the nightly's 0.05 GiB run with every interval in seconds, an 8 MB part size and a truncate threshold set as stress settings (multipart uploads that stay in flight, the truncation path), and uploads limited to 4 MiB/s, so a large upload stays in flight long enough to kill. `just trial-drill-canary` checks the checkers.
- `just trial-drill-provider tigris <gib> [options]`: a real bucket (credentials as in scripts/provider.sh), one run prefix, removed with its open multipart uploads and asserted empty. Never part of CI.
- Options (see `--help`): `--snapshot-interval` (the scheduled snapshot is a kill point, so the default 24h means a 24 h wait; 3h is a fair compromise), the other config flags (`--levels`, `--part-size`, `--concurrency`, `--truncate-page-n`, ...), `--config-overlay`, `--stop-after N`, `--min-run`, `--tps`, `--budget-*`, `--work DIR`, `--go`, `--lsr`.

## A full-size run (40 GiB) needs

- Linux, a release lsr and the pinned Go build (`just trial-drill` builds both), Python 3.11 under `uv`.
- Disk: the live database, two restores at once (twice the size), the replica's staging and the WAL: about 4 times the database, plus the ledger. The page comparison with a live copy is skipped above 4 GiB (`--live-copy-max-gib`); the ledger check stands.
- Time: generation (about 50 s a GiB), Go's and lsr's first full uploads at the link's speed, at least 90 minutes of phase 4 (level 3 is the 1 h compaction), then 24 restores, each a download plus a full scan. Plan a day.
- Budgets (each a flag; a run over any of them fails): lag 60 s once caught up, 900 s to catch up, 120 s without an upload, writer stalls 25 s, memory 256 MiB plus 32 bytes a page, WAL 1 GiB.
