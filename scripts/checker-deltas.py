#!/usr/bin/env python3
"""Lists what a change does to the checkers: the simulator's judges and oracles, the planted bugs
and the scenarios. A change to one of them is read apart from the engine change it accompanies
(AGENTS.md, Tests), and this list makes it visible on every push.

    python3 scripts/checker-deltas.py [--base REF] [--markdown]

A report, never a failing gate. The comparison is against the fork point from REF.
"""

import argparse
import re
import subprocess

# Files under crates/sim/src that decide whether a run passed or may be excused. The run loop
# and every file under run/ give the verdict (the refusal judge in run/remote_s3.rs, the WAL
# bound in run/tail.rs), so all of it counts; run/tests are scenarios. reach.rs lists the states
# the fixed seeds must reach: moving one to UNREQUIRED lets a check pass without ever running.
JUDGE = re.compile(
    r"^crates/sim/src/(oracle|clock|go_judge|contract|crash_law|failstop|budget|marks|taint|ladder|"
    r"forcing|needless_snapshot|reach|store|run(?!/tests))\b"
)
PLANT = re.compile(r"^docs/planted-bugs(/|\.md$)")
SCENARIO = re.compile(r"^crates/sim/(src/(scenario|run/tests)|tests/sim)\b")
REMOVED_TEST = re.compile(r"^-\s*(pub\s+)?(async\s+)?fn\s+(\w+)")


def kind(path):
    """The checker class a path belongs to, or None."""
    for name, pattern in (("judge", JUDGE), ("plant", PLANT), ("scenario", SCENARIO)):
        if pattern.search(path):
            return name
    return None


def removed_fns(diff):
    """Names of functions a unified diff removes."""
    return [m.group(3) for line in diff.splitlines() if (m := REMOVED_TEST.match(line))]


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--base", default="origin/main")
    p.add_argument("--markdown", action="store_true")
    args = p.parse_args()
    fork = git("merge-base", args.base, "HEAD").strip()
    rows, removed = [], []
    for line in git("diff", "--numstat", "--no-renames", fork, "HEAD").splitlines():
        added, deleted, path = line.split("\t", 2)
        if (k := kind(path)) is not None:
            rows.append((k, path, added, deleted))
            if k == "scenario" and path.endswith(".rs"):
                removed += [f"{path}: {n}" for n in removed_fns(git("diff", "-U0", "--no-renames", fork, "HEAD", "--", path))]
    out = ["### Checker deltas (judges, plants, scenarios)", ""]
    if not rows:
        out.append("None.")
    else:
        out += ["| kind | file | added | removed |", "|---|---|---:|---:|"]
        out += [f"| {k} | {path} | {a} | {d} |" for k, path, a, d in sorted(rows)]
        if removed:
            out += ["", "Functions removed from scenarios:", ""] + [f"- {r}" for r in removed]
    print("\n".join(out) if args.markdown else "\n".join(l.lstrip("#| ").replace(" | ", "  ") for l in out))


if __name__ == "__main__":
    main()
