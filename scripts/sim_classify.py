#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Replays the nightly's failing seeds on the previous night's commit and labels each one.

    uv run scripts/sim_classify.py --previous SHA --current SHA FAILED_FILE...

Each FAILED_FILE holds one replay command a line (the soaks write them to LSR_SIM_FAILED_OUT).
The previous commit is checked out in a worktree with crates/sim taken from the current commit, so
a seed draws the history it drew tonight and is judged by tonight's judges; only the engine and the
rest of the workspace are last night's (docs/decisions/D408.md). A replay that exits 0 is a
regression (the day's other changes broke it), exit 100 (nextest's "tests failed") is latent
(last night's engine fails it too: a bug the seeds had not reached, or a judge that is wrong on a
right run), and anything else (the sim crate does not build against last night's engine, a
timeout) is unknown. Never exits non-zero for a label: the soak that wrote the file is already red.
"""

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

NEXTEST_TESTS_FAILED = 100


def label(code):
    """The label for a replay's exit code; None is a replay that did not finish."""
    if code == 0:
        return "regression"
    if code == NEXTEST_TESTS_FAILED:
        return "latent"
    return "unknown"


def commands(files):
    """The replay commands in the files, in order, without repeats or blank lines."""
    seen = []
    for name in files:
        for line in Path(name).read_text().splitlines():
            line = line.strip()
            if line and line not in seen:
                seen.append(line)
    return seen


def report(rows, previous, current, between):
    """The markdown table of labels, and the commits to bisect when anything regressed."""
    out = [f"### Failing seeds replayed on the previous night's commit {previous[:12]}", ""]
    out += ["| label | replay |", "| --- | --- |"]
    out += [f"| {tag} | `{line}` |" for line, tag in rows]
    if any(tag == "regression" for _, tag in rows):
        out += ["", f"Regressions came in between {previous[:12]} and {current[:12]}:", ""]
        out += [f"- {commit}" for commit in between]
    return "\n".join(out) + "\n"


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, check=True, text=True, capture_output=True).stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous", required=True)
    parser.add_argument("--current", required=True)
    parser.add_argument("--timeout", type=int, default=1500, help="seconds a replay may take")
    parser.add_argument("--worktree", default="../sim-classify-previous")
    parser.add_argument("files", nargs="+")
    args = parser.parse_args()

    lines = commands(args.files)
    if not lines:
        print("no failing seeds named: nothing to classify")
        return 0
    tree = Path(args.worktree)
    git("worktree", "add", "--detach", str(tree), args.previous)
    shutil.rmtree(tree / "crates" / "sim")
    git("checkout", args.current, "--", "crates/sim", cwd=tree)

    rows = []
    for line in lines:
        print(f"replaying on {args.previous[:12]}: {line}", flush=True)
        try:
            code = subprocess.run(["bash", "-c", line], cwd=tree, timeout=args.timeout).returncode
        except subprocess.TimeoutExpired:
            code = None
        rows.append((line, label(code)))
        print(f"  -> {rows[-1][1]} (exit {code})", flush=True)

    between = git("log", "--oneline", f"{args.previous}..{args.current}").splitlines()
    text = report(rows, args.previous, args.current, between)
    print(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as handle:
            handle.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
