# AGENTS.md

**litestream-rs** (working name): an in-process Rust port of Litestream 0.5.x. Read `docs/PLAN.md` and `docs/decisions.md` (the format; the decisions are files under `docs/decisions/`) before any work; they fix decisions that task plans may not reopen. A change that settles a trade-off (a default, a stop or snapshot rule, a user-visible name, a cost accepted) adds its entry as a new file under `docs/decisions/` in the same pull request, marked as delegated when an agent decided it for the owner.

## The contract
- The replica is the contract: bucket layout plus LTX v3 files. Tolerant reader (everything Go v0.5.0 and later wrote), strict writer (Go v0.5.16 and later must read it).
- Behaviour may differ from Go where Go is wrong. Never silently wrong: a request that cannot be met exactly is an error, never a shorter history.
- Equality with Go is defined on restored database pages, never on LTX bytes (the LZ4 compressors differ).

## Design rules
- Invariants live in types. A value that exists is valid: constructors return `Option` or `Result`, fields are private. Prefer a type that cannot hold the bad state over a runtime check, and a runtime check over an assert.
- Closed enums for states, faults and causes; every `match` on them is exhaustive (the wildcard-arm lints enforce it). A new variant must break the build everywhere it matters.
- Sans-IO core: decisions are pure functions over typed inputs; I/O sits behind traits (`Clock`, `Sleeper`, `Entropy`, `ObjectStore` for the replica and for local staging, `WalSource`, `PageSource`, `Checkpointer`, `DatabaseSink`) so the simulator can drive every path.
- Never use bytes that were not verified on the read that produced them.
- Bounded everything: channels, retries, fan-in, memory per file. No unbounded queue. Every retry wait is capped, and a failure that persists is a typed degraded state the health handle reports (D7); it never retries silently and never spins.
- No panic in release builds. Assertions come in three tiers: `debug_assert!` for cheap pre and postconditions (positive and negative space); `invariant!(cond, BugSite::X)` for invariants whose violation release must report, a panic in debug and test builds and `Fault::Bug` in release, which rebuilds the engine instead of killing the host; the `verify` feature (`lsr_core::VERIFY`, on in the sim, fuzz and tests, off in release) for expensive checks.
- No caching and no parallelism unless a measurement in the PR justifies it.
- Production code should not grow without need; test code may. Keep it concise and readable, and prefer a type that makes an invalid state unrepresentable over code that checks for it. `just prod-lines` prints the change per crate, and CI writes it to each pull request's job summary (docs/decisions/D241.md).
- No request beyond Go's. In the same scenario lsr makes no more store requests than Go does, unless the extra request guards against something Go does wrong and makes replication safer, or avoids clearly more cost than it adds (bytes moved or other requests, in the same scenario); each such request names the Go defect, or what it saves and what it costs on a miss, in a comment at the request and in a decision file (docs/decisions/D241.md, D305). Every request is billed.

## Rust style
- The lint set is in `Cargo.toml`; gates run with `-D warnings`. No `unwrap`, `expect`, `panic`, `as`, indexing or unchecked arithmetic in non-test code. An exception is `#[expect(lint, reason = "the invariant")]` on the smallest item, never `allow`.
- Functions are at most 150 lines (clippy `too-many-lines-threshold`, a hard error, D164). A reasoned `#[expect(clippy::too_many_lines)]` is allowed for a function that is one straight-line sequence (boot, the maintenance step, the tick). No function or type exists only to carry values between two halves of a split; a helper with one caller that names no separate idea is inlined. Applied when a file is next touched, not as a repo-wide reflow.
- `unsafe` is denied workspace-wide; only the SQLite crate may opt in, one reasoned `#[expect(unsafe_code)]` per site. The one other exception is the counting allocator the memory gates install (`crates/core/tests/core/heap.rs`; `GlobalAlloc` is an unsafe trait); it lives in a test binary and is never linked into a shipped one.
- Errors are typed (`thiserror`), one enum per crate boundary, each variant carrying what a caller needs to act. No stringly errors, no `anyhow` in library crates.
- Every public item has a doc comment. Comments say why, never what. Mechanism goes in the module's `//!` doc.
- No mid-sentence em dashes in docs or comments.
- Wording (docs, error messages, log lines, CLI text, release notes) needs no approval from the owner in this repository, and no separate critique first; this overrides any global rule that asks for it. Write it plainly and land it. What the software does or promises still follows the decision rules above.

## Tests
- Test the contract, not the implementation. Every decoder error variant has a test that produces it; every enum variant of a state, fault or cause has a scenario.
- Fixtures are synthetic databases or files generated by pinned Go tools. Never a capture of anyone's real data.
- A bug fix starts with a test that fails on the old code.
- A long-lived test states its behaviour explicitly; random seeds find bugs and never pin them. A regression test is a short explicit scenario, never a seed number or a recorded run (`docs/decisions/D165.md`).
- A new plant (docs/planted-bugs.md) is a new file under `docs/planted-bugs/entries/` beside its patch, never an edit to a shared file.
- A new decision is a new file under docs/decisions/, never an edit to a shared file.
- Go compatibility is differential: generate with Go, read with Rust, and the reverse, comparing restored pages.
- Tests wait on conditions, never on the clock. No sleeps.
- A test that needs something outside the process (MinIO, Go builds, Tigris, a C compiler, disk) gets it through `lsr_core::needs` and fails without it; the only skip is the runner's `LSR_SKIP=<name>`, never under CI. A walk over files or fixtures asserts it found some. A hang is killed by nextest (`.config/nextest.toml`), not waited out.
- Property tests (`proptest`) for every codec and every pure planner. Keep each test under a second where possible.
- A crate's integration tests are one binary, `crates/<name>/tests/<name>/main.rs`, with a module per file: add a module there, not a new `tests/*.rs` file, which would link a binary of its own (lsr-compat's `layout` test refuses a second one). A test that starts the binary again as a child names its test by full path (`sidecar::exec_child`), or uses the crate root's `child_process_entry` (lsr-sqlite).

## Build and commands
- Development runs on Linux and macOS; CI runs on Linux. `just check` passes on both, but some paths differ (a Linux thread has less stack for frames, a few tests are Linux-only), so a change merges only after its own CI run is green.
- `just check` is the land gate: format, clippy, tests, and for an engine or simulator change fresh simulator seeds (`just sim-fresh`, D434). Scope while iterating: `cargo clippy -p <crate> --all-targets -- -D warnings`, `cargo nextest run -p <crate> <test name>`. [docs/developing.md](docs/developing.md) lists which tests need nothing, Docker, Go or Tigris.
- `just upstream` clones the pinned upstream sources into `.upstream/` (read-only reference: `litestream` at 1da5cb2, `ltx` at v0.5.3). [docs/go-terms.md](docs/go-terms.md) maps our terms to Go's, LTX's and SQLite's for the same things.
- Crates live in `crates/<name>` and are named `lsr-<name>` (working prefix).
- Runtime dependencies are allowed where they replace hand-written code that is not part of the replication contract or the Go-fidelity surface (owner decision, D164). Kept hand-written: the replication path, the Go flag parser and Go-compatible output, the credential chain, the YAML pipeline, the `/metrics` and `/healthz` server, the shell-words port and the slog format. Crypto and other common primitives (hashes, HMAC, hex, percent-encoding, date formatting, CRC) come from established crates, never hand-written (owner ruling, D302). Each new dependency is named in its PR with its license. Dev- and test-only dependencies that strengthen correctness checking (fuzzing, schedule exploration, sanitizer support) are welcome. Every dependency, external or `lsr-*`, is declared once in the root `[workspace.dependencies]` and referenced as `name.workspace = true`; a crate may add features, never a version or path. (The `fuzz/` crate is outside the workspace and keeps its own.)

## Branches and landing
- The repository lives on GitHub (`origin`, github.com/emschwartz/litestream-rs); work lands on its `main`, which stays green. A red fresh-seeds run on `main` (`sim-pr.yml`) stops every landing except its fix.
- Work happens on a branch in a worktree under `.worktrees/<name>` (`just spawn <name>`, from the main checkout: it branches `claude/<name>` from `origin/main` and points `core.hooksPath` at the main checkout's `scripts/hooks`, whose commit-msg hook refuses a subject `just commit-check` would refuse), with its own `CARGO_TARGET_DIR` left at the default inside the worktree. A worktree shares the main checkout's `.upstream/` (the scripts and the compat harness find it there).
- Each change is a pull request against `main` from a `claude/<name>` branch. The parent session squash-merges it, once its own CI is green on a head that holds the current `main` (`docs/decisions.md` D31; two changes that each pass alone can break together with no textual conflict, so after anything else lands the branch merges `main` in and its CI runs again), so `main` holds no merge commits and each PR is one commit whose subject is the PR title. The PR title must pass `just commit-check`. An open branch may merge `main` in to resolve a conflict (the squash drops that merge commit); it is never rebased or force-pushed. Avoid stacking PRs: after the base is squash-merged, the PR on top merges `main` in before it lands.
- A session pushes its own branch with `scripts/push-claude-branch.sh` (no arguments: it pushes the current `claude/*` branch to the same name, and is the one push allowed without a prompt) and opens its pull request when asked to. It never pushes to another session's branch or to `main`, and does not comment on GitHub unless asked. The script pushes only to an HTTPS `origin`; a checkout with an SSH `origin` pushes by other means, with the owner's say.
- Everything Claude authors here that others see (pull request bodies, issues, comments) says it was authored by Claude and names the full versioned model slug, for example "Authored by Claude (claude-opus-5-5)". It never speaks as the owner.
- Commit messages follow Conventional Commits (commitizen's default format): a subject `type(scope): summary`, imperative, lower-case after the colon, at most 72 characters, no trailing period; a blank line; a body that says why; optional footers.
  - Types: `feat` (new behaviour), `fix` (a bug), `perf`, `refactor` (no behaviour change), `test`, `docs`, `build` (dependencies, Cargo, the justfile), `ci`, `chore`, `revert`.
  - Scope: the crate without its `lsr-` prefix (`ltx`, `wal`, `core`, `store-s3`, `store-fs`, `sqlite`, `replica`, `config`, `sidecar`, `sim`, `history`, `compat`, `cli`, `fuzzing`), or `plan` for `docs/PLAN.md`, or `deps`, `ci`, `lint`. Omit it only when a change spans the whole workspace.
  - A change that breaks a public API or the replica format takes `!` after the scope and a `BREAKING CHANGE:` footer saying what breaks.
  - Decisions made mid-task are `Call: <what> (why; cost if wrong)` footers.
  - `just commit-check` checks the subjects of the commits on the branch since `origin/main` (or local `main` when there is none; `just commit-check <base>` names another).
- Write every commit message for an outsider who has not read the plans: say what the change does to the code or the behaviour, in plain words. No plan shorthand in the subject or body (task numbers like "task 8t" or "item 10", ruling and decision codes like P5, D7 or F1, spike or gap ids like S1 or G4, "phase 2 exit"). When the plan's reasoning matters, explain it in a sentence and point at the document by path, for example "see docs/decisions/D165.md". Example: `fix(store-s3): send the signed content length on empty uploads`.

## Done
A task ends at a verified commit: `just check` green on the branch (for a change under `crates/core/src` or `crates/sim/src` that includes `just sim-fresh`, fresh nightly-mix seeds, about 4 more minutes; a red seed is a failed gate, never a rerun), tests named in the task present and passing, docs updated where behaviour is described.
