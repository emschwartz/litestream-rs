#!/usr/bin/env python3
"""The unaided judge of scripts/planted-bugs.py, over fake swarm answers: no build, no swarm.

    python3 scripts/test_planted_bugs.py
"""

import importlib.util
import subprocess
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("planted_bugs", Path(__file__).with_name("planted-bugs.py"))
pb = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pb)

CLEAN = "none 300\t"


def budgeted(n: int) -> dict:
    return {"name": "p", "package": "lsr-core", "unaided": n}


def miss() -> dict:
    return {"name": "p", "package": "lsr-core", "unaided_miss": "needs a Go build"}


def found(k: int, seed: str = "0xf4300") -> str:
    return f"{k} {seed}\tseed {seed} failed at step 9: a reason"


class Verdict(unittest.TestCase):
    def verdict(self, bug: dict, got: str, clean: str = CLEAN) -> str:
        return pb.unaided_verdict(bug, got, clean)[0]

    def test_found_within_budget_passes(self):
        self.assertEqual(self.verdict(budgeted(50), found(7)), "ok")

    def test_found_on_the_last_seed_of_the_budget_passes(self):
        self.assertEqual(self.verdict(budgeted(50), found(50)), "ok")

    def test_found_over_budget_fails(self):
        self.assertEqual(self.verdict(budgeted(50), found(51)), "OVER BUDGET")

    def test_never_found_fails(self):
        self.assertEqual(self.verdict(budgeted(50), "none 50\t"), "NOT FOUND")

    def test_a_miss_not_found_passes(self):
        self.assertEqual(self.verdict(miss(), "none 300\t"), "ok miss")

    def test_a_found_miss_is_stale_and_fails(self):
        self.assertEqual(self.verdict(miss(), found(120)), "STALE MISS")

    def test_the_clean_trees_own_failure_masks_a_find(self):
        self.assertEqual(self.verdict(budgeted(300), found(250, "0xf4400"), found(250, "0xf4400")), "MASKED")

    def test_a_plant_that_did_not_apply_or_build_fails(self):
        for got in ("STALE", "BUILD\nerror[E0432]", "ERROR\nno line", "timeout in seeds 1..2"):
            with self.subTest(got=got):
                self.assertFalse(self.verdict(budgeted(50), got).startswith("ok"))


class Fields(unittest.TestCase):
    def entry(self, **kw) -> dict:
        return {"name": "e", "package": "lsr-sim", **kw}

    def test_a_swarm_reachable_entry_with_neither_is_refused(self):
        self.assertEqual(len(pb.unaided_problems([self.entry()])), 1)

    def test_a_package_outside_the_swarm_needs_neither(self):
        self.assertEqual(pb.unaided_problems([self.entry(package="lsr-ltx")]), [])

    def test_either_field_alone_is_accepted(self):
        self.assertEqual(pb.unaided_problems([self.entry(unaided=50)]), [])
        self.assertEqual(pb.unaided_problems([self.entry(unaided_miss="needs a Go build")]), [])

    def test_both_fields_an_empty_reason_and_a_bad_budget_are_refused(self):
        for kw in ({"unaided": 5, "unaided_miss": "x"}, {"unaided_miss": " "}, {"unaided": 0},
                   {"unaided": "50"}, {"unaided": True}):
            with self.subTest(kw=kw):
                self.assertEqual(len(pb.unaided_problems([self.entry(**kw)])), 1)

    def test_entries_planting_one_patch_must_agree(self):
        a = self.entry(name="a", unaided=50)
        b = self.entry(name="b", patch="a", package="lsr-core", unaided_miss="x")
        self.assertEqual(len(pb.unaided_problems([a, b])), 1)

    def test_canaries_are_exempt(self):
        self.assertEqual(pb.unaided_problems([self.entry(canary="killed")]), [])


class Touched(unittest.TestCase):
    """Which diffs can have stopped an entry's tests from killing its plant."""

    PLANT = {"docs/planted-bugs/p.patch", "crates/core/src/actor.rs"}

    def touched(self, changed: str, test: str) -> bool:
        return pb.touched({changed}, self.PLANT, {test})

    def test_its_own_files_and_the_files_of_its_tests_are(self):
        self.assertTrue(self.touched("crates/core/src/actor.rs", "crates/core/src/x.rs"))
        self.assertTrue(self.touched("crates/core/src/x.rs", "crates/core/src/x.rs"))

    def test_a_change_to_the_simulator_touches_every_entry_judged_by_it(self):
        self.assertTrue(self.touched("crates/sim/src/run.rs", "crates/sim/tests/sim/clock_reads.rs"))
        self.assertTrue(self.touched("crates/sim/src/run.rs", "crates/sim/src/failstop.rs"))

    def test_a_change_to_the_simulator_touches_no_other_crates_entry(self):
        self.assertFalse(self.touched("crates/sim/src/run.rs", "crates/core/src/x.rs"))

    def test_another_simulator_test_or_another_crate_does_not(self):
        self.assertFalse(self.touched("crates/sim/tests/sim/liveness.rs", "crates/sim/tests/sim/clock_reads.rs"))
        self.assertFalse(self.touched("crates/store-s3/src/lib.rs", "crates/sim/tests/sim/clock_reads.rs"))


class Fixes(unittest.TestCase):
    """`dangling_fixes` over a scratch repository: `main` holds one commit, a branch one more."""

    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.TemporaryDirectory()
        cls.repo = Path(cls.dir.name)

        def git(*args: str) -> str:
            env = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
                   "GIT_COMMITTER_EMAIL": "t@t", "PATH": "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"}
            return subprocess.run(["git", *args], cwd=cls.repo, check=True, text=True, env=env,
                                  capture_output=True).stdout.strip()

        git("init", "-q", "-b", "main")
        git("commit", "-q", "--allow-empty", "-m", "on main")
        cls.landed = git("rev-parse", "HEAD")
        git("checkout", "-q", "-b", "claude/work")
        git("commit", "-q", "--allow-empty", "-m", "on a branch only")
        cls.branch_only = git("rev-parse", "HEAD")

    @classmethod
    def tearDownClass(cls):
        cls.dir.cleanup()

    def flagged(self, fix: str, main: str = "main") -> list[str]:
        return pb.dangling_fixes([{"name": "e", "fix": fix}], main, self.repo)

    def test_a_commit_on_main_passes_in_short_and_full_form(self):
        self.assertEqual(self.flagged(self.landed[:9]), [])
        self.assertEqual(self.flagged(self.landed), [])

    def test_a_commit_only_a_branch_holds_is_flagged_though_HEAD_has_it(self):
        self.assertEqual(self.flagged(self.branch_only[:9]), [f"e: {self.branch_only[:9]}"])

    def test_a_commit_no_repository_holds_is_flagged(self):
        self.assertEqual(self.flagged("0123456789abcdef"), ["e: 0123456789abcdef"])

    def test_the_forms_that_name_no_commit_are_not_looked_up(self):
        for fix in ("plant", "none", "claude/work", "checker-holes (stall liveness)", "abc123"):
            with self.subTest(fix=fix):
                self.assertEqual(self.flagged(fix), [])

    def test_a_missing_main_is_one_line_saying_so(self):
        got = self.flagged(self.landed, "origin/main")
        self.assertEqual(len(got), 1)
        self.assertIn("origin/main is missing", got[0])


if __name__ == "__main__":
    unittest.main()
