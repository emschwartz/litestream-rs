#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""The long tier's reach gate: sums the nightly's long shards and fails when depth went unreached.

    uv run scripts/long-reach-gate.py DIR

DIR holds the sim-reach-long.json each shard wrote (any depth below it). Each file names, under
"depth", the keys that must be reached (crates/sim/src/marks.rs, DEPTH_KEYS) and the fewest runs
the shards must have finished together (DEPTH_MIN_RUNS); the sums are judged here and the lists
live only in the simulator. Exit 0 when every key is above zero over enough runs, 1 when one is
not, 2 when there are no files to judge. docs/decisions/D420.md says why the shards are summed
and not judged one by one.
"""

import json
import sys
from pathlib import Path


def judge(reports: list[dict]) -> tuple[bool, list[str]]:
    """Whether the summed reports reached every deep key over enough runs, and the lines to print."""
    if not reports:
        return False, ["no shard wrote a reach: nothing to judge"]
    required: list[str] = []
    min_runs = 0
    total: dict[str, int] = {}
    for report in reports:
        depth = report.get("depth")
        if not depth:
            return False, ["a shard's reach has no depth section: it ran a simulator without the gate"]
        required += [key for key in depth["required"] if key not in required]
        min_runs = max(min_runs, depth["min_runs"])
        for key, n in report["reach"].items():
            total[key] = total.get(key, 0) + n
    runs = total.get("depth.runs", 0)
    lines = [f"{len(reports)} shards, {runs} runs (at least {min_runs} needed)"]
    ok = runs >= min_runs
    if not ok:
        lines.append("too few runs to judge depth: the shards were slow, or one never started")
    for key in required:
        n = total.get(key, 0)
        lines.append(f"{key}: {n} of {runs} runs" + ("" if n else "  UNREACHED"))
        ok = ok and n > 0
    return ok, lines


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    reports = [json.loads(path.read_text()) for path in sorted(Path(argv[1]).rglob("sim-reach-long.json"))]
    ok, lines = judge(reports)
    print("\n".join(lines))
    if not reports:
        return 2
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
