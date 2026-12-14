#!/usr/bin/env python3
"""Delete cargo build output in worktrees whose PR has merged.

Each worktree has its own target/ of several GB. Only a worktree that is clean and
sits at the exact head its merged PR was squashed from is touched, and only cargo's
profile directories go: target/evidence and other records stay.
"""

import json
import shutil
import subprocess
import sys
from pathlib import Path

BUILD_DIRS = ("debug", "release", "sim", "planted-bugs", "doc")


def run(*args: str) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout


def main() -> None:
    dry_run = "--dry-run" in sys.argv[1:]
    common = run("git", "rev-parse", "--path-format=absolute", "--git-common-dir")
    root = Path(common.strip()).parent
    prs = json.loads(
        run("gh", "pr", "list", "--state", "merged", "--limit", "200",
            "--json", "headRefName,headRefOid")
    )
    merged = {(pr["headRefName"], pr["headRefOid"]) for pr in prs}
    for tree in sorted((root / ".worktrees").glob("*")):
        if not (tree / ".git").is_file() or not (tree / "target").is_dir():
            continue
        git = ("git", "-C", str(tree))
        branch = run(*git, "rev-parse", "--abbrev-ref", "HEAD").strip()
        head = run(*git, "rev-parse", "HEAD").strip()
        if (branch, head) not in merged or run(*git, "status", "--porcelain").strip():
            continue
        for name in BUILD_DIRS:
            path = tree / "target" / name
            if path.is_dir():
                print(f"{'would remove' if dry_run else 'removing'} {path}")
                if not dry_run:
                    shutil.rmtree(path)


if __name__ == "__main__":
    main()
