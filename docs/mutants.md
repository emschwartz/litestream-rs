# Mutation testing

`just mutants <crate>` runs cargo-mutants 27.1.0 over `lsr-<crate>` with nextest, four jobs, the tree copied with
its `.git`, results in `target/mutants/mutants.out/`. It runs on demand for a whole crate, and on pull requests for the changed lines only (`just mutants-diff`, docs/planted-bugs.md). Phase 2's exit criterion is that every
survivor in `ltx` and `core` is killed by a test or listed here with a reason. `ltx` meets that; `core` is part way
(see its section).

## Scope: which test-only code is mutated

Test-only helper code is mutated only where product correctness depends on it (the decision in issue #22).
A mutant in a test helper weakens a test rather than the engine, so it is worth a run and a triage only when
nothing else would notice the helper being wrong.

- **Mutated:** `crates/core/src/mem.rs`, the in-memory store. It is public, other crates test against it, and
  the simulator uses it as its reference model of an object store. `crates/core/src/conformance.rs`, the
  shared checks the real S3 and filesystem stores must pass: a check that stops checking would let a broken
  store through.
- **Excluded** in `.cargo/mutants.toml` (`exclude_globs`): `crates/core/src/source/fake.rs` with its
  submodules (the scripted WAL, database and checkpointer fakes) and `crates/core/src/restore/mem_sink.rs`
  (the in-memory restore target). They are checked another way:
  `crates/compat/tests/compat/live_matches_sim.rs` compares the simulator's SQLite model with real SQLite. The
  exclusion drops `cargo mutants --list -p lsr-core` from 1705 mutants to 1569 (102 in `fake.rs`, 34 in
  `mem_sink.rs`); `mem.rs` keeps its 24 and `conformance.rs` its 49. A run that wants them anyway passes
  `--no-config`.

## ltx

Every mutant not listed below is caught or unviable (does not compile). Tests added for the first run's
survivors: `tests/ltx/pins.rs`, the `tests` modules of `checksum.rs`, `encoder.rs`, `frame.rs`, `ids.rs`, `time.rs`
and `page.rs`.

Tally (581 generated, about 7 minutes at four jobs): first run 29 missed, 477 caught, 68 unviable, 7 timeouts;
final run 3 missed (all equivalent, below), 503 caught, 68 unviable, 7 timeouts (all below).

### Equivalent (no input can tell the mutant from the original)

| Where | Mutation | Why |
| --- | --- | --- |
| `checksum.rs` `DbChecksum::toggle` | `FLAG \| (a ^ b)` becomes `FLAG ^ (a ^ b)` | Both operands carry bit 63 (the type only holds flagged values), so `a ^ b` has it clear and OR and XOR of the flag agree. |
| `identity/counter.rs` `be16`, `varint`, `serial_int` | `(x << n) \| byte` becomes `^` | The shift leaves the low bits zero and the byte fits them, so the operands never overlap. |
| `identity/counter.rs` `locate` | `reads > MAX_SCHEMA_PAGES` becomes `==` | `reads` grows by one and the walk returns at the first read past the cap, so it is never above the cap without having been equal to it first. |
| `identity.rs` `local_against_replica`, `Check::begin` | the guards `reader.header().page_size() != page_size` becomes `false` and `last.page_size() == page_size` becomes `true` | The boot stops with `PageSizeChanged` before it calls the check when the WAL's page size is not the replica's, and `page_size` is read from the same replica prefix the restore reads, so neither guard fails on a path the actor reaches. Kept as a typed refusal rather than a read at the wrong size. |
| `ids.rs` `Txid::from_str` | `(raw << 4) \| digit` becomes `^` | The shift leaves the low nibble zero and `digit` is below 16, so the operands never overlap. |
| `index.rs` `put_uvarint` | `(v & 0x7f) \| 0x80` becomes `^` | `v & 0x7f` has bit 7 clear, so OR and XOR of `0x80` agree. |

### Detected by non-termination (cargo-mutants reports TIMEOUT)

Each makes a loop spin forever, so any test that reaches it hangs and the run kills it. That is a failing
test, not a survivor, but it is reported separately and slower than a catch.

| Where | Mutation | Loop that spins |
| --- | --- | --- |
| `decoder.rs` `Decoder::feed` | body replaced by `Ok((0, None))` | every caller's feed loop makes no progress |
| `decoder.rs` `Decoder::feed_raw` | body replaced by `Ok((0, None))` | same |
| `decoder.rs` `feed_raw` `self.unit.len() < need` | `<` becomes `==` or `<=` | a full unit is never processed, so no bytes are consumed |
| `decoder.rs` `ReadDecoder::next_event` `self.pos == self.len` | `==` becomes `!=` | the buffer is never refilled, or is refilled forever |
| `decoder.rs` `read_retrying` | match guard becomes `true` | every read error is retried forever |
| `index.rs` `put_uvarint` `value >= 0x80` | `>=` becomes `<` | the shift loop never ends for a multi-byte value |

### Second run: the whole crate

`cargo mutants -p lsr-ltx --test-package lsr-ltx --test-tool nextest --jobs 4 --timeout 240` at commit
`b754be6`: 714 mutants in 23 minutes, 610 caught, 8 missed, 96 unviable, no timeouts. The loops in the table
above now end as failures, not timeouts: nextest's own deadline (`.config/nextest.toml`) kills the hanging
test before cargo-mutants' timeout. No survivor revealed a bug.

| Where | Mutation | Resolution |
| --- | --- | --- |
| `index/lookup.rs` `check_page` (6 mutants) | its guards and its `pgno > commit` comparison | Gone. `check_page` restated `PageSequence::push`'s first two checks (above the commit, then the lock page) for an entry `decode_frame` is handed; index entries come from an index already checked against the header, so no test reached the copy. Both now call `PageSequence::fits`, which the streaming decoder's tests pin. |
| `page.rs` `DbPages::get` (2 mutants) | returns `0` or `1` | Caught: `a_database_holds_the_pages_up_to_its_length` now reads the length back. lsr-core and lsr-sqlite read it, but this crate's tests did not. |

## core

**Status: met.** The first run was stopped at 899 of 1463 mutants (about eight hours on four shared
cores). The second run, over both test packages, finished, and every one of its survivors is killed by a
test, equivalent or explained (see the two "Second run" sections and "Kept test helpers" below). The exit
bar, zero unexplained survivors, is met for `core`. Which test doubles are mutated is settled in "Scope"
above; the survivors of the excluded files are no longer listed. The third run, a whole-crate sweep, is the
current record: see "Third run: the whole crate" below, whose tables supersede the earlier ones where they differ.

The recipe needed one change before it could run at all: `core` has a guard test that lists the tracked files
with git, cargo-mutants copies the tree without `.git` by default, and so the unmutated baseline failed and no
mutant was tested. `just mutants` now passes `--copy-vcs true`.

Tally of the first run so far: 491 caught, 88 missed, 13 timeouts, 307 unviable. Of the 88 missed,
31 are now caught by new tests (each run again and confirmed caught), 1 is equivalent, 7 are in the store
conformance harness (now caught: "Kept test helpers" below), and 49 were left open; the second run caught or
explained every one of those it has reached.

This run executes `lsr-core`'s own tests only. The actor's widest tests are the simulator's scenarios in
`lsr-sim`, which a `-p lsr-core` run does not execute. A trial with `--test-package lsr-core --test-package lsr-sim`
reached two of the actor's survivors before it was stopped for time: it caught `Actor::request_snapshot` (since
also caught by a core test) and missed `actor.rs:573:13`. The second run executes both packages.

### Caught by new tests (31)

31 survivors were killed by tests added for them; the list is in this file's git history. They are not listed because the tests now guard them.

### Equivalent (no input can tell the mutant from the original)

| Where | Mutation | Why |
| --- | --- | --- |
| `pages.rs` `PageChecksumTable::truncate` | `keep < self.top` becomes `<=` | At `keep == top` nothing is held above `keep`, so cutting or not leaves the same slots; only a spare chunk of zeros stays allocated. |
| `layout.rs` `FileKey::from_str` | `(raw << 4) \| digit` becomes `^` | The shift leaves the low nibble zero and `digit` is below 16, so the operands never overlap. |
| `plan.rs` `extend` | `>` becomes `>=` in the preference and reach comparisons | `preference` ends in the file's own range, so two distinct files never tie; a file ending at the reach can win only when nothing passes it, and `push` then refuses it as the original's `None` does. |
| `plan.rs` `Sweep::next` | `<` becomes `<=` | `sweep_order` ends in the key, unique per file, so two heads never compare equal. |
| `plan.rs` `AsOfPlanner::expected_after` | `>` becomes `>=` in the preference comparison | Same as `extend`: `preference` ends in the file's own range, so two distinct files never tie. |

### In the store conformance harness (caught since)

`conformance.rs` is the suite every `ObjectStore` runs, built only for tests. A mutant here does not change the
engine: it makes the suite ask less of a store, and the stores in this repository are correct, so they pass the
weaker suite too. The first two runs left these seven; the suite's self-tests (`conformance/tests.rs`) now
catch them, see "Kept test helpers" below. Line numbers are those of the first run.

| Where | Mutation |
| --- | --- |
| `conformance.rs:28:9` | replace <impl fmt::Display for Failure>::fmt -> fmt::Result with Ok(Default::default()) |
| `conformance.rs:61:9` | replace <impl Wake for ThreadWaker>::wake with () |
| `conformance.rs:99:9` | replace Harness::fail_next_commit_after_publish -> bool with true |
| `conformance.rs:111:9` | replace MemHarness::listing_last_modified -> Self with Default::default() |
| `conformance.rs:128:9` | replace <impl Harness for MemHarness>::fail_next_commit_after_publish -> bool with false |
| `conformance.rs:379:8` | delete ! in commit_error_may_leave_the_object_visible |
| `conformance.rs:634:5` | replace exact_or_marked -> bool with true |

### Reported as TIMEOUT (13)

cargo-mutants reports a timeout when the tests stop finishing, which for these is a loop that no longer ends.
That is a failing test, not a survivor. The second run reports twelve of them again, at new line numbers, and
its timeout table names the loop each one spins; `retry.rs:205:9` is caught outright there.

| Where | Mutation |
| --- | --- |
| `actor.rs:383:27` | replace match guard now < prev with true in Actor::clock |
| `actor.rs:383:31` | replace < with > in Actor::clock |
| `actor.rs:1116:61` | delete ! in Actor::ready_work |
| `compact.rs:371:9` | replace Reader::refill -> Result<bool, CompactError> with Ok(true) |
| `compact.rs:382:16` | replace > with >= in Reader::refill |
| `compact.rs:396:25` | replace >= with < in Reader::step |
| `maintain.rs:457:72` | replace > with == in plan_level |
| `maintain.rs:457:72` | replace > with >= in plan_level |
| `maintain.rs:535:5` | replace created_after -> Result<bool, FileInfo> with Ok(true) |
| `restore.rs:508:16` | replace < with == in apply_file |
| `restore.rs:508:16` | replace < with > in apply_file |
| `retry.rs:205:9` | replace Core<S, P, E>::wait_after -> Option<Duration> with Some(Default::default()) |
| `store.rs:80:9` | replace ReadLen::get -> u64 with 0 |

### Second run: both test packages, survivors resolved

The second run is `cargo mutants -p lsr-core --test-package lsr-core --test-package lsr-sim --iterate`, so
the simulator's scenarios count as well as core's own tests, and mutants an earlier run caught are skipped.
Line numbers in this section are those of commit `ec5bc07`. This section covers the survivors it had
reported when the first batch was taken (the files `actor.rs` to `upload.rs` in its order); the next
section covers the rest.
Survivors of the first run that are not listed here were caught in the second run: the simulator's tests or
tests added since then kill them.

Tally of this batch: 45 missed and 13 timeouts. Of the 45 missed, 28 are caught by new tests, 9 are
equivalent, 1 is explained but not killed (it costs one listing), and 7 are the harness survivors already
explained above. The 13 timeouts are all explained below.
No survivor revealed a bug.

| File | Killed | Equivalent | Explained | Harness | Timeout |
| --- | --- | --- | --- | --- | --- |
| `plan.rs` | 4 | 6 | | | |
| `recover.rs` | 1 | | | | |
| `sync.rs` | 3 | | | | |
| `store.rs` | | 1 | | | 1 |
| `layout.rs` | | 1 | | | |
| `retry.rs` | 1 | | | | |
| `upload.rs` | 2 | | | | 1 |
| `created_at.rs` | 3 | | | | |
| `actor.rs` | 14 | 1 | 1 | | 3 |
| `conformance.rs` | | | | 7 | |
| `compact.rs` | | | | | 3 |
| `maintain.rs` | | | | | 3 |
| `restore.rs` | | | | | 2 |
| Total | 28 | 9 | 1 | 7 | 13 |

#### Caught by new tests (28)

28 survivors were killed by tests added for them; the list is in this file's git history. They are not listed because the tests now guard them.

#### Equivalent (9)

| Where | Mutation | Why |
| --- | --- | --- |
| `plan.rs:110:13` | `ContiguousChain::push`: `!snapshot && touches` becomes `\|\|` | Both callers push only a file that passes all three conjuncts: `extend` takes its `best` from the level 0-8 sweep, through `next_if(touches(.., chain.reaches()))`, and only `if info.key.range().max() > chain.reaches()`; `AsOfPlanner::extend` pushes the heap top of the same sweep, entered when it touched a reach no later than this one, after `if info.key.range().max() <= reach { break; }`. |
| `plan.rs:111:13` | same, `touches && max > reaches` becomes `\|\|` | Same callers. |
| `plan.rs:111:28` | same, `max > reaches` becomes `>=` | Same callers. |
| `plan.rs:363:70` | `straddles`: `max > one_past` becomes `>=` | Both callers (`straddling_file`, `lazy_straddler`) return first `if files.iter().any(\|info\| info.key.range().max() == one_past)`, so no file they pass in ends at `one_past`. |
| `plan.rs:396:66` | `extend`: `preference(&info) > preference(&held)` becomes `>=` | The preference (last transaction, level, first transaction) is the whole key, and an inventory holds each key once, so two different files never tie. |
| `plan.rs:432:45` | `explain_shortfall`: `max > requested` becomes `>=` | A usable file that touches the reach and ends at the requested transaction is eligible for that target, so the base or the sweep would have taken the chain to the target and there is no shortfall to explain. |
| `store.rs:141:49` | `build_listing`: `name > low` becomes `>=` | `low` is the cursor's canonical key name, and every store (`MemStore`, `store-fs`'s `classify`, `store-s3`'s list response) puts a name in `unrecognized` only when `parse_file_name` fails on it, which a canonical name never does. (`MemStore::plant_unrecognized` is documented as taking a name that is not a key.) |
| `layout.rs:266:30` | `FileKey::from_str`: `(raw << 4) \| digit` becomes `^` | The first run's entry in the table above: the operands never overlap. |
| `actor.rs:767:53` | `Actor::absorb`: `Observed::of(.., !self.more_wal)` loses the `!` | The `Observed` built there goes only to `after_sync`, which reads `synced_frames` (through `over_truncate`) and the count of transactions written, never `through`. |

#### Explained, not killed (1)

| Where | Mutation | Why |
| --- | --- | --- |
| `actor/maintain.rs:931:54` | `Actor::prune_unit`: `keys.len() == listing.files.len() && listing.next.is_some()` becomes `\|\|` | The two differ only when the page holds a key past the bound and another page follows. `through` is then the last prunable key's end instead of the bound, which costs one more staging listing on the next tick (it finds nothing left at or below the bound and records the bound); no file is deleted or kept differently. They cannot differ at all while each prune bound is the end of a staged level-0 file (the confirmed transaction, the level-1 end compacted from those files) or one below the newest staged file (the newest staged file is then the page's last key and no page follows). A bound that is not a staged end needs staging and the replica to disagree on key boundaries, a state no test builds; the cost if wrong is one listing. |

#### Harness (7)

The seven `conformance.rs` survivors are the ones the first run left, at the same lines. The suite's
self-tests now catch them; see "Kept test helpers" below.

#### Timeouts (13): the loop that spins

Each makes a loop stop ending; the tests that reach it hang and are killed, which is a failing test, not a
survivor. For the actor and maintenance mutants other tests also fail outright; the ones that hang are named.

| Where | Mutation | Loop that spins |
| --- | --- | --- |
| `actor.rs:397:27` | replace match guard now < prev with true in Actor::clock | After one reported clamp the clock answers the first instant forever, so the actor never sees time pass and `retention_failure`'s tick loop (actor tests) follows `Next::At` forever. Also fails `a_failed_prune_blocks_nothing_else`. |
| `actor.rs:397:31` | replace < with > in Actor::clock | Every forward step reads as a step back, the same frozen clock and the same loop. Also fails `a_failed_prune_blocks_nothing_else`. |
| `actor.rs:1173:61` | delete ! in Actor::ready_work | The upload task counts as ready when it is idle, so `next` is always `Now` and `retention_failure`'s loop follows it forever; `settle` panics as never settled in three other tests. |
| `compact.rs:371:9` | replace Reader::refill with Ok(true) | The end of an input is never reported, so `Reader::step` refills from an empty read forever. |
| `compact.rs:382:16` | replace > with >= in Reader::refill | An empty read counts as more input: the same loop. |
| `compact.rs:396:25` | replace >= with < in Reader::step | A consumed chunk is never refilled, so `Reader::step` loops on an empty remainder. |
| `maintain.rs:472:72` | replace > with == in plan_level | A source file that begins at the destination's last transaction counts as above it, so the level always has a window to compact again and `retention_failure`'s loop never reaches the retention delete. Also fails `a_crash_between_prunes_boots_clean`. |
| `maintain.rs:472:72` | replace > with >= in plan_level | Same. |
| `maintain.rs:555:5` | replace created_after with Ok(true) | The day's snapshot always counts as taken, so retention, which follows it, never runs and `retention_failure`'s loop follows each window's `Next::At` forever. Also fails `a_crash_between_prunes_boots_clean`. |
| `restore.rs:508:16` | replace < with == in apply_file | The read loop ends only on a chunk of exactly the read length; past the end every read is empty, forever (every actor test that restores). |
| `restore.rs:508:16` | replace < with > in apply_file | The loop never ends on a short chunk: the same. |
| `store.rs:80:9` | replace ReadLen::get with 0 | Every read returns nothing, and the uploader's read loops (`same_bytes` and the staged copy) end only on a chunk shorter than `ReadLen::get`, now 0. |
| `upload.rs:198:17` | replace && with \|\| in upload_tick | A tick with work returns at once with nothing put and `Next::Now`, so `files_per_tick_is_honoured_and_asks_to_step_again`'s loop ticks forever. Also fails `a_tick_that_fails_keeps_what_it_confirmed`. |

### Second run, the rest: survivors resolved

The second run finished: 586 mutants in 78 minutes, 349 caught, 131 unviable, 85 missed, 21 timeouts. The
first batch above is 45 of the missed and 13 of the timeouts; this section is the other 40 missed and 8
timeouts. Line numbers are those of commit `ec5bc07`, as above.

| File | Killed | Equivalent | Timeout |
| --- | --- | --- | --- |
| `verify.rs` | 8 | | 1 |
| `verify/dry_run.rs` | 1 | 2 | |
| `maintain/retain.rs` | 3 | 3 | 1 |
| `maintain/state.rs` | 3 | | |
| `actor/state.rs` | 5 | | |
| `upload.rs` | 2 | | 6 |
| Total | 22 | 5 | 8 |

The other 13 missed were in `source/fake.rs` (11) and `restore/mem_sink.rs` (2), which are now excluded
from mutation (see "Scope"), so they are not listed. No survivor revealed a bug.

Tally of the whole second run, both batches: of 85 missed, 50 are caught by new tests, 14 are equivalent,
1 is explained but not killed, 7 are the conformance-harness survivors (caught since, below) and 13 are in
the files now excluded. All 21 timeouts are explained. No survivor in `core` is unexplained.

#### Caught by new tests (22)

22 survivors were killed by tests added for them; the list is in this file's git history. They are not listed because the tests now guard them.

#### Equivalent (5)

| Where | Mutation | Why |
| --- | --- | --- |
| `verify/dry_run.rs:37:9` | `DigestSink::reset` becomes `Ok(())` | Restore resets the sink only to apply a whole chain again from transaction 1, and that chain writes every page any earlier attempt wrote (at its newest version) or truncates it away, so nothing a reset would have cleared reaches the checksum. |
| `verify/dry_run.rs:118:9` | the dry run's `Counting::delete` becomes `Ok(())` | `restore_within` never deletes: restore, the planner, the inventory and the created-at time ledger only list and read. |
| `maintain/retain.rs:273:82` | `hole`: `max() > snapshot` becomes `>=` | A file that ends at the newest snapshot's end starts at or below it, so it never starts past `reach + 1`, and `reach.max(..)` leaves `reach`, which is already at least the snapshot's end, unchanged. |
| `maintain/retain.rs:287:12` | `hole`: `reach < newest` becomes `>` | `reach` only takes file ends, so it never passes `newest` and `>` is never true; and `<` is true only when the newest file is a level-9 file that does not start at 1, which `gate` holds as a malformed snapshot before it calls `hole`. |
| `maintain/retain.rs:537:37` | `self_check`: guard `Some(chain.reaches()) == inventory.newest()` becomes `true` | No rule deletes the last file of a level, so the newest file survives every job, and a `Latest` plan of the rest is either no plan or one that reaches the rest's newest, which is the listing's. |

#### Test doubles (20)

Seven were the conformance-harness survivors, caught since (see "Kept test helpers"). The other thirteen
were in `source/fake.rs` and `restore/mem_sink.rs`, which are no longer mutated: a mutant there changes what
a test asks of the engine, not what the engine does, and the fakes are checked against real SQLite by
`crates/compat/tests/compat/live_matches_sim.rs` (see "Scope").

#### Timeouts (8): the loop that spins

| Where | Mutation | Loop that spins |
| --- | --- | --- |
| `upload.rs:331:17` | replace < with == in same_bytes | The comparison ends only on a chunk of exactly the read length; past the end both reads are empty and equal, forever (every actor test that boots against a replica tail). |
| `upload.rs:331:17` | replace < with > in same_bytes | It never ends on a short chunk: the same. |
| `upload.rs:389:17` | replace < with == in decodes | The decode loop reads empty chunks past the end forever. |
| `upload.rs:389:17` | replace < with > in decodes | Same. |
| `upload.rs:592:17` | replace < with == in copy_verified | The staged copy reads empty chunks past the end forever. |
| `upload.rs:592:17` | replace < with > in copy_verified | Same. |
| `verify.rs:757:20` | replace < with > in Walk::read | The walk's read loop never ends on a short chunk and reads empty chunks forever (every `Depth::Contents` test). |
| `maintain/retain.rs:362:15` | replace <= with > in Found::wake_at | Retention only names wake instants past the newest created-at time, which the anchor never reaches, so `retention_failure`'s tick loop (actor tests) follows `Next::At` forever. Also fails `a_covered_level_zero_file_wakes_when_it_is_old_enough`. |

### Third run: the whole crate

`cargo mutants -p lsr-core --test-package lsr-core --test-package lsr-sim --jobs 4 --minimum-test-timeout 60`
at commit `aa572a1`, every mutant (no `--iterate`): 2003 mutants in three hours, 1204 caught, 55 missed,
692 unviable, 52 timeouts. Line numbers in this section are those of `aa572a1`. No survivor revealed a bug.

| Resolution | Missed |
| --- | --- |
| Caught by a new or widened test | 30 |
| Gone: the code was simplified so the mutant no longer exists or is now caught | 15 |
| Equivalent, listed below and in `docs/mutants-escapes.txt` | 10 |

The survivors fell into a few classes, each fixed as a class:

- **Text nothing read.** Debug and Display output and failure messages (`Env`'s Debug, `ReadLockHold`'s Debug,
  `SinkOp` and `PublishLeft` in restore errors, the fix hint of a missing test resource). Where the text is a
  contract (an operator's message, a trace that must print the same from run to run) a test now reads it.
- **Guards a caller or a contract already implies.** Checks that a caller's own filter, the planner's
  contract or an earlier gate makes always true: `extend`'s reach check before `push`, `inside_file`'s end
  check, `pending_at_boot`'s preference, the frame-index-0 special cases in boot recovery, `match_last_page`'s
  start-only guard, retention's missing-tail hole, `after_sync`'s unread `through` flag, `fetch_ahead`'s
  short-chunk stop. These were removed, with a debug assertion where the fact is worth stating. A guard
  that protects a type's invariant or acts as a safety net stays and is listed as equivalent below.
- **Checkers never fed bad input.** The planner's verify-only contiguity re-check, retention's self-check and
  the fail-closed rule for test resources (`need`, `minio`) passed under weakened mutants because no test
  handed them what they exist to refuse. Each now has the bad input as a table row.
- **Rules stated twice.** Retention's "keys alone delete this level-0 file" and maintenance's "a level is
  backing off" each had a copy whose boundary no test reached; each copy now calls the one the tests pin
  (`by_keys`, `backing_off_until`), and `ContiguousChain::push` orders its checks so each one decides.
- **Behaviour no test asked for.** A sync stopped at its byte cap asks to run again at once; unsynced bytes
  after a WAL restart; an acknowledged id learned at boot survives a relist; a quiet tick behind an upload
  does not open the WAL; a matching replica tail is read once at boot; switching retention on deletes at
  once; a maintenance success clears its degraded state; the per-task retry memory (now unit-tested).

Earlier rows that no longer hold: the second run's equivalents `plan.rs:110:13`, `111:13` and `111:28`
(`ContiguousChain::push`, now caught after its checks were reordered), `plan.rs:432:45` (`explain_shortfall`,
the comparison is gone), `actor.rs:767:53` (`absorb`, the flag is gone), `maintain/retain.rs:287:12` (`hole`,
the check is gone) and `maintain/retain.rs:537:37` (`self_check`, now caught).

#### Re-run of the timeouts

The 52 timeouts came from the machine, not from loops: the run shared it with other builds. A second pass,
`cargo mutants -p lsr-core --test-package lsr-core --test-package lsr-sim --timeout 240 --iterate` at
`7feee08` (after the fixes above, so it also tried every mutant of the changed code) and with nothing else
running, tested 647 mutants: 431 caught, 19 missed, 197 unviable, no timeouts. Line numbers in this
subsection are those of `7feee08`.

| Resolution | Missed |
| --- | --- |
| Caught by a new or widened test | 14 |
| Gone: the code was simplified | 3 |
| Equivalent, listed below | 1 |
| A bug, fixed in its own pull request | 1 |

The classes are the same:

- **Behaviour no test asked for.** A snapshot job whose step the witness cap holds stays due
  (`snapshot_job`'s reset guard); the created-at batch takes each unresolved file once and only the needed
  file's failure ends a resolve (`resolve_counted`, `read_batch`); a staged file longer than one read is
  decoded whole (`witness.rs` `decode`); `env_text` reads a variable that is set.
- **Text nothing read.** `created_at_many_agrees_with_created_at` put distinct created-at times but compared
  the store only with itself; it now also checks each slot holds its own file's time.
- **Rules stated twice.** `level_zero_need` searched the level again for the file the scan was on; the scan
  now hands it the files after that one. `lose_staged` compared before taking a maximum it could take
  directly. `Need::ahead` had no caller.
- **A bug.** `recover.rs:813:22` (`restarted`): a restarted WAL whose new end lands exactly on the synced end,
  with a committed transaction of the old generation still chaining from it, was followed as a plain restart
  instead of reported as a broken read lock and snapshotted, so that transaction never reached the replica.
  The fix, its test and a planted-bug entry are on branch `claude/fix-restart-at-synced-end`.

#### Equivalent (11)

| Where | Mutation | Why |
| --- | --- | --- |
| `layout.rs:273:30` | `FileKey::from_str`: `\|` becomes `^` | As before: the shifted value has a clear low nibble. |
| `plan.rs:562:65` | `extend`: `preference(info) > preference(&held)` becomes `>=` | As before: the preference ends in the file's own range, so two files never tie. |
| `store.rs:170:49` | `build_listing`: the lower bound for unrecognized names becomes `>=` (now `on_page`) | As before: an unrecognized name never equals a key name. |
| `store.rs:512:9` | the default `ObjectStore::batch_width` becomes `1.try_into().unwrap()` | The default is `NonZeroUsize::MIN`, which is one. |
| `maintain/retain.rs:313:82` | `hole`'s filter, `max() > snapshot`, becomes `>=` (now `past_snapshot`) | A file ending at the snapshot's end opens no hole and leaves the reach where it is; the filter only bounds the walk to the few files past the snapshot. |
| `maintain/retain.rs:336:37` | `latest_unplannable`: guard `chain.reaches() == newest` becomes `true` | The planner returns a `Latest` plan only when it reaches the newest eligible transaction, the listing's newest. Kept as a runtime check, as the design rules prefer to an assertion. |
| `maintain/retain.rs:647:37` | `pinned_chain`: guard `chain.reaches() == restore_point` becomes `true` | A `Txid` plan exists only when it reaches the target (`plan_unchecked`). Kept as a runtime check. |
| `verify/against.rs:202:17` | `compare`: guard `commit == live.commit.get()` becomes `true` | Both sides hold every page up to their own commit (`read_live` reads the whole plan, the restore sink holds what the chain wrote), so pages that all agree mean the commits agree. Kept as a runtime check. |
| `verify/dry_run.rs:37:9` | `DigestSink::reset` becomes `Ok(())` | As before: the chain applied after a reset rewrites or truncates every page an earlier attempt wrote. |
| `verify/dry_run.rs:120:9` | the dry run's `Counting::delete` becomes `Ok(())` | As before: a restore never deletes. |
| `actor/maintain.rs:1591:54` | `prune_unit`: `more`'s `&&` becomes `\|\|` | The newest staged file is listed and is above the bound, so a whole page taken implies a next page. The two differ only on a listing past one page (1000 files) whose bound stops mid-page, and then only by one extra listing on the next tick. |

### Kept test helpers: `mem.rs` and `conformance.rs`

The suite's self-tests in `crates/core/src/conformance/tests.rs` run its cases against a wrapped `MemStore`
that breaks one promise and require the case to fail, with a message that names the check. They also pin the
harness behaviour the cases rely on.

| Test | Promise or behaviour | Kills (first-run line numbers) |
| --- | --- | --- |
| `a_store_that_reads_back_nothing_after_a_late_failed_commit_fails_the_suite` | after a commit that fails once its object is published, reads agree with the listing | `379:8` (`delete !`), `128:9` (returns false), `28:9` (empty message) |
| `a_store_that_lists_another_exact_created_at_fails_the_suite` | a listed created-at time is the committed one or marked last-modified | `634:5` (`exact_or_marked` true), `28:9` |
| `a_harness_that_cannot_inject_skips_the_late_commit_case` | the trait's default declines to inject, so a store that cannot be made to fail late is not failed for it | `99:9` (default true), `379:8` |
| `the_mem_harness_injects_a_late_commit_failure` | the in-memory harness does inject | `128:9` |
| `the_last_modified_harness_lists_last_modified` | the second in-memory harness really lists last-modified times, so the suite runs once in each listing mode | `111:9` |
| `block_on_resumes_a_future_that_was_woken` | `block_on` resumes a future that woke itself before it returned pending | `61:9`, by non-termination (below) |

Run: `just mutants core --file crates/core/src/conformance.rs --file crates/core/src/mem.rs`, `lsr-core`'s
own tests, at commit `dfc7886`. 73 mutants (49 in `conformance.rs`, 24 in `mem.rs`): 29 caught, 43 unviable,
1 timeout, 0 missed. No survivor in either file.

| File | Mutants | Caught | Unviable | Timeout | Missed |
| --- | --- | --- | --- | --- | --- |
| `conformance.rs` | 49 | 15 | 33 | 1 | 0 |
| `mem.rs` | 24 | 14 | 10 | 0 | 0 |

The one timeout is `conformance.rs:65:9`, `ThreadWaker::wake` replaced by `()`: the woken future is never
polled again because `block_on` stays parked, so `block_on_resumes_a_future_that_was_woken` hangs and is
killed. That is a failing test, not a survivor; no test can see a thread that never unparks other than by
waiting for it. Most of the unviable mutants replace a function returning `Result<(), Failure>`, a key, a
created-at time or a listing with `Default::default()`, which those types do not implement.

The four-job run filled the disk after 70 mutants and reported four of them unviable from the failed build
(`conformance.rs:65:9`, `71:5`, `504:12`, `mem.rs:103:9` with 0). They were run again at one job, with the
three it had not reached, and the tally above counts the second result.

### Fail-stop (#115): equivalent survivors of `just mutants-diff`

| Where | Mutation | Why |
| --- | --- | --- |
| `pages.rs` `Seeding::add` | `min() > from` becomes `>=` | The extra file it calls pending is the confirmed one; a quiet mark at or below the confirmed transaction is trimmed in `Actor::observe_lag` before any read. |
| `actor/lag.rs` `Actor::observe_lag` | `retain(txid > replicated)` becomes `>=` | `only_quiet_pending` reads the marks from the transaction after the replicated one, so a kept mark equal to it is never read. |

### Catch-up over the 2026-11-24 merges: equivalent survivors of `just mutants-diff`

`just mutants-diff a5ee2d837~1` over pull requests 330 to 357: 322 mutants, 196 caught, 80 unviable, 44 missed, 2
timeouts. Every miss but the three below got a test (short-listing memory and plan, retention gate, write hold,
listing replacement, seeded quiet marks, the provider names of `needs.rs`).

| Where | Mutation | Why |
| --- | --- | --- |
| `maintain/short.rs` `Remembered::starts` | `<` becomes `<=` in the above-top test | `above` is read only when `plan.active` holds the level, and `plan()` builds `active` from levels at or below the top. |
| `maintain/short.rs` `lowest` | `>` becomes `>=` | `lowest` is `None` on the first iteration, so the `at > 0` check is redundant there. |
| `identity.rs` `local_against_replica` | the guard `reader.header().page_size() != page_size` becomes `false` | The only caller, `Actor::boot`, already stops with `PageSizeChanged` when the WAL header's page size differs from the replica's; the guard is a kept defensive check. |

### Boot functions moved to `actor/boot.rs`: equivalent survivors of `just mutants-diff`

The move made every line of the boot's code a changed line. Of the three mutants it missed, the gate's
`held` got a test (`the_gate_holds_the_newer_of_staging_and_the_takeover_record`); these two are equivalent.

| Where | Mutation | Why |
| --- | --- | --- |
| `actor/boot.rs` `boot_recover` | `behind`'s `<` becomes `<=` | The staged file is the newest one left in staging after the boot's drops, so its id is at most `gate.local`, the newest id staging held when the boot began. Where it equals the tip, `gate.above(tip)` (`local < tip`) is false and `wanted` is `None` as before. |
| `actor/boot.rs` `boot_recover` | the guard `matches!(verdict, Some(Recovered::Continue(_)))` becomes `true` | `vouched` holds for `Continue` and `WalRestarted`; `WalRestarted` comes only from a running position (`recover.rs` `restarted`), and the boot judges a `PositionSource::Boot`, so the verdict is always `Continue` here. |

## wal

`cargo mutants -p lsr-wal --test-package lsr-wal --test-tool nextest --jobs 4 --timeout 240` at commit
`d5d92c8`: 170 mutants in 6 minutes, 112 caught, 13 missed, 45 unviable, no timeouts. After the fixes below,
157 mutants, 112 caught, 45 unviable, none missed. No survivor revealed a bug.

| Where | Mutants | Resolution |
| --- | --- | --- |
| `scan.rs` `generation_unchanged`, `commit_follows`, `verified_before`, `checksum_before` | 4 (`<` becomes `>` on a short read) | Gone. Five call sites compared `read_at`'s count with the buffer's length, and only `read_page`'s was tested at that boundary; elsewhere a short read leaves zeros that fail the following checksum anyway, so no test told the comparisons apart. One helper, `read_full`, now makes the comparison for all five. |
| `scan.rs` `read_at` | 1 (the `Interrupted` retry becomes an error) | Caught: `open_retries_an_interrupted_read`. |
| `header.rs` `WalHeader::checkpoint_seq` | 1 | Caught: `header_decodes_every_field` decodes a header whose sequence is 7, not only 0. |
| `frame.rs` `WalOffset`'s Display | 1 | Caught: the same test reads it, since error messages name offsets with it. |
| `testing.rs` `page` | 6 | Equivalent (escape line): the mixing steps of the test-data generator. A weaker mixer still gives deterministic pages that differ by seed and page number, and changing the generator would change every recorded simulator history. The rest of `testing.rs` (the WAL builder and its checksums) stays mutated, since the simulator builds its WALs with it. |

## store-fs

`cargo mutants -p lsr-store-fs --test-package lsr-store-fs --test-tool nextest --jobs 4 --timeout 240` at commit
`6f7f909`: 140 mutants, 79 caught, 32 missed, 29 unviable, no timeouts. Adding `--test-package lsr-sim`, whose
`MemFs` drives the same store, caught 2 more. After the tests below: 105 caught, 5 missed (the equivalents
below), 30 unviable. No survivor revealed a bug.

One class covers 21 of the survivors: each filesystem call the store tolerates one error kind from (a file
already gone on delete, abort or scratch removal; a directory already made; a scratch name already taken; a
hard link the filesystem cannot make) was never failed with that kind or with one it must not tolerate. A
test-only `Faulty` filesystem (`crates/store-fs/src/tests/faults.rs`) fails one chosen call with one chosen
kind, and seven table tests drive each call both ways. Two getters (`Meta::is_empty`,
`DirEntryInfo::is_symlink`) are read back by new assertions.

### Equivalent (3)

| Where | Mutation | Why |
| --- | --- | --- |
| `filesystem.rs` `RealFs::sync_dir`, `File::sync_all` | replaced by `Ok(())` | An fsync that does nothing shows only after a power loss. The crash tests in `docs/planted-bugs.toml` (`delete-without-dir-sync` among them) check that the store makes the call, and the LazyFS rig checks the real syscall. |

## replica

`cargo mutants -p lsr-replica --test-package lsr-replica --test-tool nextest --timeout 240` at commit `1e1d181`:
568 mutants, 263 caught, 91 missed, 213 unviable, 1 timeout. Adding `--test-package lsr-cli --test-package
lsr-sidecar`, whose tests drive the replicator end to end, caught 8 more. The final run adds `--all-features`, so
the test-only half-stack gate in `stack.rs` is mutated too. No survivor revealed a bug in the engine.

The survivors fell into a few classes. Display and Debug texts nobody read are now read. Error guards that treat one
`io::ErrorKind` as "absent" are now fed an error they must not absorb. Answers the replicator handle gives in rare
states (a forked child, a thread that died after its loop, a stop cut off by a tick from before its deadline, a
first boot that panics) each got a scenario. Pass-throughs (the meters, the reader-tracking checkpointer, the
executor's waker, the system park) are driven directly: the meters by the store conformance suite, the park by a
clock that reads scripted instants. Four places were simplified instead of tested:

- the integrity check's open flags, which the URI's `mode=ro` already implies;
- the rule keeping the first problems, moved into one function so its boundary is tested;
- the first-boot answer's arm for a drain before the boot, which the phase set under the same lock already gives;
- the lag the thread counts itself, which dropped a staged-but-not-uploaded term the engine's own lag clock
  always covers with an earlier time.

### Equivalent

| Where | Mutation | Why |
| --- | --- | --- |
| `local.rs` `ReplaceFs` and `PublishFs` `sync_scratch` and `sync_dir`, `sync_dir` | replaced by `Ok(())` | An fsync that does nothing shows only after a power loss. The publish and replace order tests check the calls are made in order. |
| `thread.rs` `Worker::connection` | guard `opened == self.shared.database` becomes `true` | The path naming another file between the open and the check needs a rename inside one call. The swap before the open is tested (`a_database_replaced_after_a_panic_is_degraded_and_not_reopened`). |
| `thread.rs` `Progress::advance` | `>` becomes `<` on the unsynced WAL bytes | Committed WAL bytes past the synced position, while the engine can measure, exist only between two steps of one turn, and no health snapshot a test can wait for shows that moment. |
| `thread.rs` `Worker::ran` | guard `!idle` becomes `true` | The engine never answers an idle tick with "run again now". The guard keeps the thread from spinning if it ever did. |
| `thread.rs` `Worker::count` | guard `*files > 0` becomes `true` or `>=` | A sync event with no files comes only from a maintenance step that neither reached the committed end nor found a reset WAL, which no deterministic test produces. |
| `scheduled.rs` `Scheduled::kept_restore_point` | replaced by `None` | What the engine keeps from retention for a failing verify shows only as files retention leaves days later. The engine's keeping is tested in lsr-core. |
| `stack.rs` `spawn` | `stack / 2` becomes `stack * 2` | The test-only half-stack gate doubled instead of halved still passes every suite: it only loses the headroom margin it exists to prove. |

## store-s3: classify and listing

`LSR_SKIP=minio,toxiproxy,tigris cargo mutants -p lsr-store-s3 --test-package lsr-store-s3 --test-tool nextest
--jobs 4 --timeout 240 -f crates/store-s3/src/classify.rs -f crates/store-s3/src/list.rs` at commit `db94eb9`:
85 mutants, 69 caught, 5 missed, 11 unviable, no timeouts. The tests that need MinIO, Toxiproxy or Tigris were
skipped. After the tests below: 74 caught, 0 missed, 11 unviable. No survivor revealed a bug.

| Where | Mutants | Resolution |
| --- | --- | --- |
| `classify.rs` `S3Code::from_name` | 3 (the `AllAccessDisabled`, `InvalidDigest` and `InvalidRange` arms deleted) | Caught: `code_is_read_from_the_body` now reads each of the three names. |
| `list.rs` `name_bounds` | 2 (returns `None`, or made-up bounds) | Caught: `a_page_s_bounds_span_its_files_and_unrecognized_names`. The bounds are what the listing compares across pages to refuse one that went backwards. |
