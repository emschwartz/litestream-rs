#!/usr/bin/env bash
# One commit subject against the Conventional Commits form AGENTS.md sets: 'type(scope): summary',
# lower-case after the colon, at most 72 characters, no trailing period. Git's own merge subjects
# pass. Shared by `just commit-check` and the commit-msg hook, so the two cannot drift.
set -euo pipefail
subject="$1"
case "$subject" in Merge\ *) exit 0 ;; esac
pattern='^(feat|fix|perf|refactor|test|docs|build|ci|chore|revert)(\([a-z0-9-]+\))?!?: [^A-Z].{0,70}[^.]$'
if [ "${#subject}" -gt 72 ] || ! printf '%s' "$subject" | grep -Eq "$pattern"; then
    echo "bad commit subject (${#subject} chars): $subject" >&2
    echo "subjects must be 'type(scope): summary', at most 72 characters (see AGENTS.md)" >&2
    exit 1
fi
