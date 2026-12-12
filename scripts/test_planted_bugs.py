#!/usr/bin/env python3
"""The unaided judge of scripts/planted-bugs.py, over fake swarm answers: no build, no swarm.

    python3 scripts/test_planted_bugs.py
"""

import importlib.util
import os
import subprocess
import sys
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


class Patches(unittest.TestCase):
    """`missing_patches` over a scratch patch directory holding `kept.patch` alone."""

    def test_an_entry_whose_patch_is_gone_is_flagged_and_one_whose_patch_exists_is_not(self):
        with tempfile.TemporaryDirectory() as d:
            Path(d, "kept.patch").write_text("")
            bugs = [{"name": "kept"}, {"name": "alias", "patch": "kept"}, {"name": "gone"},
                    {"name": "renamed", "patch": "deleted"}]
            self.assertEqual(pb.missing_patches(bugs, Path(d)),
                             ["gone: gone.patch", "renamed: deleted.patch"])


class Reaping(unittest.TestCase):
    """What a plant leaves running and holding the lock, killed where there is no /proc."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.lock = Path(self.dir.name) / "lock"
        saved, pb.LOCK = pb.LOCK, self.lock
        self.addCleanup(setattr, pb, "LOCK", saved)
        self.started: list[subprocess.Popen] = []
        self.addCleanup(lambda: [(p.kill(), p.wait()) for p in self.started])

    def spawn_holding_lock(self, *argv: str) -> subprocess.Popen:
        fd = os.open(self.lock, os.O_RDWR | os.O_CREAT, 0o644)
        os.set_inheritable(fd, True)
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", *argv], pass_fds=(fd,))
        os.close(fd)
        self.started.append(child)
        return child

    def test_a_process_left_holding_the_lock_is_killed(self):
        child = self.spawn_holding_lock()
        pb.reap_lock_holders()
        child.wait(timeout=10)
        self.assertNotEqual(child.returncode, 0)

    def test_a_run_waiting_for_the_lock_is_spared(self):
        # The argument lands in the command line, as the script's name does for a waiting run.
        child = self.spawn_holding_lock("scripts/planted-bugs.py")
        pb.reap_lock_holders()
        with self.assertRaises(subprocess.TimeoutExpired):
            child.wait(timeout=1)


class Compiles(unittest.TestCase):
    """compile_problems over a scratch repository: a file per plant, "BAD" is what does not build."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        root = Path(self.dir.name)
        self.tree = root / "tree"
        self.tree.mkdir()
        saved, pb.TREE = pb.TREE, self.tree
        self.addCleanup(setattr, pb, "TREE", saved)

        def git(*args: str) -> str:
            return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=self.tree,
                                  check=True, text=True, capture_output=True).stdout

        self.git = git
        git("init", "-q")
        (self.tree / "a.txt").write_text("one\ntwo\nthree\n")
        (self.tree / "b.txt").write_text("x\n")
        for i in range(8):
            (self.tree / f"c{i}.txt").write_text("x\n")
        git("add", ".")
        git("commit", "-qm", "base")
        self.head = git("rev-parse", "HEAD").strip()
        self.patches = root / "patches"
        self.patches.mkdir()
        self.checks = 0

    def patch(self, name: str, path: str, old: str, new: str) -> Path:
        (self.tree / path).write_text((self.tree / path).read_text().replace(old, new))
        diff = self.git("diff")
        self.git("checkout", "--", path)
        out = self.patches / name
        out.write_text(diff)
        return out

    def check(self) -> str | None:
        self.checks += 1
        built = "".join(p.read_text() for p in self.tree.glob("*.txt"))
        return "error: BAD" if "BAD" in built else None

    def problems(self, patches: list[Path]) -> list[str]:
        return [name for name, _ in pb.compile_problems(patches, self.head, self.check)]

    def test_patches_that_compile_apply_in_one_round_and_one_check(self):
        good = [self.patch("p1.patch", "a.txt", "one", "uno"), self.patch("p2.patch", "b.txt", "x", "y")]
        self.assertEqual(self.problems(good), [])
        self.assertEqual(self.checks, 1)

    def test_a_patch_that_does_not_compile_is_named_and_the_others_are_not(self):
        patches = [self.patch("p1.patch", "a.txt", "one", "uno"), self.patch("p2.patch", "b.txt", "x", "BAD"),
                   self.patch("p3.patch", "a.txt", "three", "tres")]
        self.assertEqual(self.problems(patches), ["p2.patch"])

    def test_patches_over_the_same_lines_get_rounds_of_their_own(self):
        patches = [self.patch("p1.patch", "a.txt", "two", "dos"), self.patch("p2.patch", "a.txt", "two", "BAD")]
        self.assertEqual(self.problems(patches), ["p2.patch"])

    def test_a_bad_patch_among_many_costs_a_few_checks_not_one_each(self):
        patches = [self.patch(f"c{i}.patch", f"c{i}.txt", "x", "BAD" if i == 5 else "y") for i in range(8)]
        self.assertEqual(self.problems(patches), ["c5.patch"])
        self.assertLessEqual(self.checks, 8)

    def test_a_patch_that_applies_nowhere_is_named(self):
        stale = self.patches / "stale.patch"
        stale.write_text(self.patch("tmp.patch", "a.txt", "one", "uno").read_text().replace("one", "gone"))
        self.assertEqual(self.problems([stale]), ["stale.patch"])


if __name__ == "__main__":
    unittest.main()
