# Planted bugs

"A bug fix starts with a test that fails on the old code" is checked once, by the author. This ledger
checks it again every night: each defect fixed on `main` is put back into a scratch tree and the tests
that caught it must fail.

- `docs/planted-bugs/entries/<name>.toml` holds one entry each: the fix commit, the package, and the
  tests that must fail (fields below). One file per entry, so adding an entry never edits a file
  another open branch also appends to.
- `docs/planted-bugs/<name>.patch` re-introduces the defect. It is the fix's production change reversed
  and re-expressed against the current tree, because later renames stop the fix commit's own diff
  applying. Only production code is touched; the tests stay as they are.
- `just planted-bugs [--only NAME]` runs it: the named tests must first pass on a clean copy of HEAD,
  then fail one by one with the patch applied. A test that loops is killed after 90 s and counts as a
  kill (the table says "timeout"). Results: `killed`, `SURVIVED` (a defect in the tests), `STALE` (the
  patch no longer applies), `BUILD` (the planted tree does not compile), `BROKEN` (a named test is red
  or missing on the clean tree), `ERROR`. Anything but `killed` fails the run.
- Two canary entries check the runner itself and always run, `--only` or not: `canary-no-op` (a
  comment added) must report `SURVIVED` and `canary-fatal` (the wrong CRC table) must report
  `killed`. Before every verdict the runner also checks that the scratch tree is at this checkout's
  HEAD. A canary that misreports, or a tree at another commit, fails the run.
- One run at a time. The scratch tree and its target dir are shared, so a run first takes a lock on
  `target/planted-bugs/lock` and waits for any holder (`--no-wait` refuses instead, with exit 2).
  Every build and test process inherits the lock, so a run killed mid-way holds it until the last
  process it left exits; a new run never applies its patches under an old run's cargo or tests.
  Each build and test command runs in a session of its own, emptied when it ends or times out, so
  a test's child that a planted bug never stopped does not outlive it (Linux, through `/proc`).
- `just planted-bugs-names` (part of `just check`) fails when an entry names a test no `fn` defines, the renamed-test case that left an entry unable to run until the nightly, or a `fix` written as a commit that `origin/main` does not hold (a branch's commit vanishes in the squash merge). `just planted-bugs-diff BASE [K/N]` runs only the entries a pull request can have affected (its diff touches the entry, the patch, a file the patch edits or a file that defines a named test, or the patch no longer applies; or it touches `crates/sim/src`, whose judges decide every named test defined in `crates/sim`); CI runs it on pull requests in up to four shards of 12 entries, about 5 minutes for 12 entries and about 30 minutes a shard for the whole ledger.
- `just planted-bugs --shard K/N` runs every N-th entry from the K-th, plus the canaries; the nightly runs eight shards.
- `just planted-bugs-unaided [seeds] [--shard K/N]` asks a different question and judges it
  (docs/decisions/D299.md): with no named test run, does the swarm still fail on each plant within
  the entry's `unaided` budget? An entry in lsr-sim or lsr-core carries `unaided = <seeds>` or
  `unaided_miss = "<why>"`; `just planted-bugs-names` (in `just check`) refuses one with neither.
  Found later than its budget, or never, fails; a marked miss that the swarm now finds in `seeds`
  seeds fails as stale. Nightly in eight shards. `just planted-bugs-judge-test` (in `just check`)
  checks the judge over fake rows.
- A new fix adds an entry and a patch in the same commit as the fix. A `STALE` patch is re-expressed
  against the current tree, or the entry is retired with a reason under "Absent and retired entries" below.
- An entry's `patch` field names another entry's patch when the same production change is planted
  against the tests of a second package (most often a `-sim` entry beside its core one), so each
  distinct patch exists once.
- `just planted-bugs-apply` runs `git apply --check` on every patch in seconds. It is in `just check`
  (so CI's `check` job) and runs nightly too (`.github/workflows/nightly.yml`): a change that moves
  a line a patch needs re-expresses the patch in the same pull request.
- `just planted-bugs-compile` plants every patch and runs `cargo check --workspace --all-targets
  --all-features`, no test, so a patch that applies but no longer builds fails the pull request
  that broke it (CI job `planted-bugs-compile`, when the diff touches crates, the patches or the
  lockfile). Patches that apply together are planted together, so a run is a few workspace checks,
  not one per patch; a round that fails is checked patch by patch to name the stale one. It shares
  the scratch tree and lock with `planted-bugs`. Not in `just check`, which stays quick.
- On a platform without `/proc` (macOS) the runner clears what a plant left running by killing
  whatever still holds the run lock once a command ends (a `sidecar::exec_child` that the planted
  bug never stopped); on Linux it kills the command's session.

Mutation testing covers the lines a pull request changes: `just mutants-diff` (CI job `mutants-diff`)
runs `cargo mutants --in-diff` over `lsr-core` and `lsr-ltx`. A missed mutant fails the job unless
`docs/mutants-escapes.txt` lists it with its reason in `docs/mutants.md`.

## Entry fields

An entry file's name is its `name` with `.toml` appended; the runner refuses one that differs.

```
  name     short unique name; the patch is docs/planted-bugs/<name>.patch
  fix      the commit that fixed it (provenance; the patch is its production change re-expressed
           against the current tree, because later renames stop the commit's own diff applying).
           A commit must be an ancestor of origin/main, which `--names` checks: use the squash
           commit once the pull request lands, and `claude/<branch>` until then, never a commit
           of the branch itself. Any other text (`plant`, `none`, a note) is not looked up.
  package  the cargo package whose tests are run
  tests    nextest name substrings (`test(~x)`); each must fail when planted, one run apiece
  test_bin optional: restrict the run to one integration-test binary (cargo `--test`)
  features optional: cargo features to build the package with, for a test behind one that is
           not a default (a list of names)
  patch    optional: the patch's name when it is not `name`, so one defect can be planted
           against the tests of a second package
  (an entry whose `fix` is "plant" is no fixed defect: it proves a checker catches a bug class
  it was built for, with the checker's own test named)
  canary   optional, on the two canary entries only: the verdict the runner must report,
           `survived` (the no-op patch) or `killed` (the patch that breaks a test for certain).
           Any other verdict on a canary fails the run: the runner itself is broken.
  bin      optional: run the unit tests of one binary target (cargo `--bin`), for a package
           with no library, such as lsr-cli
  unaided  required for an lsr-sim or lsr-core entry unless `unaided_miss` is set: the seeds,
           counted from the fixed base, within which the swarm must fail with the plant applied
  unaided_miss
           the one sentence saying why the swarm cannot reach the plant; the run fails if it does
           (entries that plant one patch carry the same field)
```

## Absent and retired entries

Entries that are not in the ledger, each with its reason. A retirement adds a bullet here.

- snapshot-retry-lists-again (retired: a snapshot begins from its own step and keeps no retry to lose, `docs/decisions/D757.md`; snapshot-waits-for-an-empty-step plants the wait that needed one, unproven-snapshot-planned-at-once the listings it saved).
- short-commit-object-kept, short-commit-object-kept-sim and replace-short-deleted (retired: no commit deletes a short object now, `docs/decisions/D377.md`; short-upload-deleted plants the delete).
- held-budget-ignored (retired with the 256 MiB cap on the parts a buffered upload holds, `docs/decisions/D309.md`: the parts in flight are the `concurrency` setting whatever the part size; buffered-width-pinned-to-one plants a cut back to one part).
- databases-scans-dir-entries (retired: `databases` now scans a `dir` entry, D274, so its bug is the behaviour; databases-prints-dir-entries-unscanned plants the opposite).
- a6e3e38 (level-0 retention oracle: it fixed the test, retention code is unchanged, so there is nothing to plant).
- the verify hang fix (test-only: no production code to plant).
- ab0021d (a feature: reverting it does not compile).
- staged-file-cannot-follow (bf78f6d) and staged-snapshot-of-earlier-wal (be104a7), retired with the code they planted into: the listing's header link between a staged file and the replica's newest, which the boot witness replaced (2fb603f); the rules they guarded are planted as the witness-* entries.
- page-size-after-vacuum (b352aba): its arm (an unusable newest staged file still names its page size) decides only with an empty replica, where every staged file is pending and the boot's check of staged files deletes an unusable one first.
- other-writer-stop-forgotten-sim (a9da6c6): since a boot refuses replica files that neither the WAL nor a takeover record vouches for, a restart after a stop for another writer's file above staging stops again with or without the stop record, so the scenario cannot tell; the record still decides the case of another writer at the engine's next id, which the core entry plants.
- replica-page-size-unread-sim (7bf9707): seed 0x13's run no longer reaches the boot it pinned once the engine asks for a takeover record before deleting staged files (one more tick changes the interleaving); the test stays as a regression run, and the core entry plants the defect.
- other-writer-stop-forgotten (a9da6c6) and stop-record-not-kept (a939338): the stop record they planted into is gone (68d2d90). A restart after a stop for another writer now stops by the boot's refusal: of files above staging (boot-gate-refuses-nothing) or of a divergence under the engine's next id (boot-divergence-snapshots-above-another-writer).
- regrown-wal-one-commit-sim (a8092ab): it planted the simulator's model, which records a commit at every mark of a WAL regrown with its salts. The seed-0x2b2 history reached it only through a running engine whose position sat at the start of the regrown generation, after a bucket rollback and a power loss left it there (D173 removed the handling of both). Today the engine's own frame follows every WAL restart, so a regrowth always rewrites a frame the engine has staged and the engine snapshots at the committed end, which the model already knows; no scenario written against today's engine stages a file at an earlier regrown mark, and 1,107 unaided swarm seeds found no failure with the plant applied. The recorded history stays as a plain regression run.
- journal-created-only-on-debt-cli (6f700f9a), retired with the confirmed floor (D107): a sidecar run that replicates confirms an upload, which raises the floor, so every such run writes a record whatever the "neither read nor wrote" rule does, and no end-to-end test can see the rule; journal-created-only-on-debt plants it against core runs. The floor itself left the engine with D173, so that retirement now stands only as history.
- failstop-no-commit-hook (c8b9c90), gate-hides-a-taken-hook (70f61c6) and failstop-stop-app-without-exec-allowed (c5881f5), retired with the commit hook and the refusal of `stop-app` without `-exec` (`docs/decisions/D192.md`): writes are now held by a write lock the replicator keeps, which every writer meets whatever set it up, so there is no hook to leave out or replace and no refusal to drop; gate-never-taken and gate-never-taken-replica plant the lock not taken, and gate-leaks-its-flag is re-expressed against the busy handler.
- container-host-unchecked, creds-continuation-dropped, creds-empty-aws-var-ignored, creds-files-read-after-environment, creds-merge-keeps-config-error, creds-unreadable-file-skipped, imds-token-fallback-narrow, process-version-unchecked, web-identity-before-env-keys, retired with the hand-written credential chain they planted into (docs/decisions/D620.md): aws-config now reads the shared files, the container and instance metadata services, web identity and `credential_process`. What lsr still decides itself (the environment's keys by Go's names, the `LITESTREAM_*` copy, the profile checks Go makes at load) is checked against Go by the compat differentials `dropin_creds` and `dropin_roles`, which need the Go dumper and run longer than a plant's 90 s, so no entry names them.
- failstop-judged-before-the-boot-snapshot (c5881f5), retired when the rule it broke was reversed (`docs/decisions/D201.md`): the boot is now judged once it has decided how to start, before its snapshot is staged, which is what the plant did; failstop-held-until-the-boot-snapshot plants the old rule as the defect.
- held-back-copy-followed-by-the-passive-sim (claude/barrier-frames): no `barrier.rs` history fails with the plant applied, with the reader leaving at any of the 255 calls a tick can number, so the simulator's barrier oracle no longer sees the PASSIVE copy the plant causes; held-back-copy-followed-by-the-passive plants the same patch against the core tests, which kill it. The scenario stays as a regression run.
- chain-tip-ignored-sim (claude/latest-head): the drawn history in `regrown_tail.rs` passes with the chain check planted out, and the case needs a lying-disk power loss, a redo that regrows the newest replicated frame byte for byte and a wiped meta directory, which no short explicit scenario in the simulator reaches; chain-tip-ignored plants the same patch against the core tests, which kill it. The scenario stays as a regression run.
- level-jumps-to-the-newest-input-sim (claude/level-holes), retired when a level compacts once per window (`docs/decisions/D242.md`): the scenario needed several level-1 files in one window followed at once by a level-2 compaction from a carried listing, which now takes a backlog of more than 32 level-0 files, and the engine writes the level-2 file after the last of them from a fresh listing, so the planted carry no longer decides the outcome; the core entry level-jumps-to-the-newest-input plants the same defect. The scenario stays as a regression run.
- sweep-lists-staging-whole (3853a92), retired with `sweep_staged`: the boot's sweep and its witness pass became one pass (`docs/decisions/D219.md`), and witness-lists-staging-whole plants that pass listing staging whole.
- sim-course-file-not-read-in-slot (claude/boot-local), retired with the slot read it planted into (`docs/decisions/D263.md`): a local course no longer stages a snapshot, so no file in a slot is a full image and reading the slot changed no answer.
- boundary-snapshot-keeps-page-table (claude/boundary-snapshot-pages), retired with the snapshot after a TRUNCATE it planted into (`docs/decisions/D263.md`): a TRUNCATE now takes no snapshot, so no page check runs at that boundary; truncate-proof-after-an-unseen-reset and the other truncate-proof plants guard what replaced it.
- compaction-writes-over-its-output (40f58942), retired with the read of a compaction's output key before its write (`docs/decisions/D246.md`): the read guarded a key a listing did not show, which only a lagging listing could leave (D173), and compaction-reads-its-output-key-first plants the read back as the defect.
- part-mismatch-deletes-the-key (claude/staged-parts) and rejected-replace-deletes (40f58942), retired with the delete after a rejected level-0 write they planted into (`docs/decisions/D280.md`): no rejected write deletes its key now, and rejected-write-deletes-the-key plants the delete back for every rejection, killed by the same tests for a rejected part and a rejected replace.
- compact-rejected-output-kept (blind plant 10 of the recall pilot, issue #127), retired with the delete after a checksum refusal of a compaction output (`docs/decisions/D280.md`): keeping the refused output is now the rule, since the key may hold an earlier attempt's sound output; refused-output-deletes-the-key plants the delete back.
- drop-forgets-the-id-in-doubt (claude/ownership-ledger), retired with the ledger's id in doubt it planted into (`docs/decisions/D600.md`): a drop no longer keeps a doubt to forget, and a put an earlier process lost that lands later is the accepted limit D600 names.
- replica-replaced-on-one-read and tail-judged-from-one-read (27936dd33), retired when transient lying reads were removed from the fault model (`docs/decisions/D748.md`): `judge_tail` and `taken` now trust one verified read instead of repeating reads to break ties.
- merge-oldest-copy-wins (plant), retired with its two scenarios (`docs/decisions/D600.md`): it checked that the excuse for a merge sent again over inputs another writer replaced never hid a wrong merge, and without the bridge no history the simulator draws reaches that excuse.
- in-flight-create-only-upload-sent-whole and in-flight-create-only-upload-sent-whole-sim (claude/abort-merge-on-refusal), retired with the code they planted into (`docs/decisions/D769.md`): the patch made a merge output, or a level-0 send, begun create-only go on to its refused commit after the store's first refusal, instead of being aborted and begun again as a replace. That is now what the engine does, so nothing can plant it. The scenario of the simulator half stays, renamed `create_only::an_upload_in_flight_at_the_first_refusal_is_refused_too_and_is_no_waste`.
- merge-output-keeps-its-planned-mode-sim (claude/bytes-untaken), retired when a merge output begun create-only after the store's refusal was aborted and begun again as a replace (`docs/decisions/D479.md`): that restart kept the waste of a stale mode to one slice, under the healthy tail's bound. The restart is gone (`docs/decisions/D769.md`), so by reading the simulator fails such an output again; the entry is not back, because no run has shown its scenario still reaches the state or measured its budget. The core entry merge-output-keeps-its-planned-mode plants the same defect, and `run::tail::tests::only_a_refusal_no_engine_could_foresee_is_excused` holds the judge's side. The scenario stays as a regression run.
- clock-window-is-permission (0a03798f6), retired with the signing-window branch of the classifier it planted into: every refusal is one `Denied` since 51ad82bca, so an AccessDenied that names the clock and one that does not come out the same and no branch decides it. The test `a_signature_outside_its_time_window_is_the_clock` stays and asserts that every such answer is `Denied`.
- boot-fails-on-a-missing-newest-file-sim (feae726f4), retired when a rejected upload stopped deleting its key (`docs/decisions/D280.md`): the scenario got its believed newest file that the replica lacks from a size-mismatch upload whose key the engine then deleted, and now the key stays, so the boot's read of it succeeds and the plant is never reached (instrumented: 62 reads of the newest file in the scenario, none missing). The scenario stays as a regression run, and the core entry boot-fails-on-a-missing-newest-file plants the same patch against the unit test that gives the replica without the file.
- late-retry-forgets-the-failures (claude/sim-gray), retired when a retry's wait began to run from the end of its tick (`docs/decisions/D276.md`): a retry never comes late any more, so the planted reset of the failure count has nothing to do; retry-waits-from-tick-start plants the fix's absence, and the gray test stays as a regression run.
- download-capped-at-the-stall-bound-ureq, upload-capped-at-the-stall-bound-ureq, ureq-write-stall-unbounded, download-ceiling-too-low-ureq (claude/part-deadline) and pool-smaller-than-a-batch (efc92fe3f), retired with the ureq client they planted into (`docs/decisions/D589.md`): the -reqwest twins plant the two stall caps, body-write-stall-unbounded plants the unwatched body write, and reqwest has no request-wide ceiling or idle-pool size to cut.
- idle-settle-budget-ignores-the-check-interval (claude/sim-lived-time), retired when an idle engine stopped booking level-0 checks that cannot find anything (`docs/decisions/D398.md`). The plant cut the idle check's settle budget back to a flat 200 ticks. That budget had to cover an engine that checked every few seconds until a whole listing deleted an aged file. Now the engine stops checking after one check that finds nothing. With the plant applied, its test `ladder::an_idle_engine_checking_retention_often_settles_by_the_whole_listing` still passes. So does the same history with a check every 50, 100, 250, 500 and 1000 ms, and a history whose clock steps back 15 or 25 s before the idle check. The swarm found no failure in its budget of 300 seeds. The test stays as a regression run.
- failstop-trip-on-degraded-sim and failstop-trip-on-first-failure-sim, retired with the age trip (51c0d33ff, `docs/decisions/D603.md`): that change deleted their patches and the entries of the same names without `-sim`, and left these two aliases behind. `planted-bugs --names` now refuses an entry whose patch is gone.
- damage-hold-ends-on-an-idle-level, retired when the planner lost its write access to the maintenance state (517507084): `decide` takes `&MaintainState`, so planning a level as idle cannot end a hold over a damaged input. Only `settle_damage`, on what a listing shows, ends one, and `maintain::tests::a_hold_over_a_damaged_input_ends_only_on_what_a_listing_shows` still pins its rules.
- carried-listing-forgets-an-output, carried-listing-ages-per-hop, carried-listing-decides-a-delete and idle-check-rebooked, retired with the carried listing and the settled flag (`docs/decisions/D614.md`): the code they planted into is gone. level-jumps-to-the-newest-input is retired with them: the carried listing was the only way a pass planned from a listing that knew only the newest file of a level, and the check that the source follows its destination is held by short-pass-plans-past-a-hole and compaction-leaves-a-hole-unchecked.
- created-at-dropped-beside-a-directory (claude/cli-truth), retired with `lsr files`, the command whose `--created-at` flag it planted into (`docs/decisions/D767.md`).
- created-at-error-text-doubled (claude/concise-defects), retired with the response parsers it planted into (`docs/decisions/D625.md`): the SDK reads an answer now, and a created-at time that does not parse is `CorruptCause::BadCreatedAt` straight from the object's metadata, whose text lives in lsr-core and names no header. The other plants on the hand-written request layer were re-expressed against the SDK's interceptors and the store's calls.
- boot-corrupt-replica-file-fails-with-staged (claude/boot-tail-reads), retired when the listing step stopped downloading a newest file that staging lacks (`docs/decisions/D766.md`): recovery could pass over such a file that did not verify, with files staged, only because that step had verified it a moment before. Recovery's read is now the first, so the boot fails, which is what the patch planted. `with_staging_behind_a_bad_read_of_the_replicas_newest_file_is_never_another_writer` holds that such a boot neither stops for another writer nor deletes anything.

## Plants cited by behaviour rows

A behaviour row (`docs/behavior.toml`, rendered into `docs/BEHAVIOR.md`) that cites `plant::<name>`
claims its tests kill that entry's bug class, so it must also cite a test the entry runs: the
entry's package and a test filter that matches (`crates/compat/tests/compat/behavior.rs`, in `just
check`). Through `just evidence-fresh`, against `cargo nextest list`, every cited test must exist
and each cited plant must be backed by one that is not ignored, since this ledger's run starts no
ignored test. The nightly run of the ledger then makes each such citation true.