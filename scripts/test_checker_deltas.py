"""Tests for checker-deltas.py: python3 scripts/test_checker_deltas.py"""

import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("checker_deltas", Path(__file__).with_name("checker-deltas.py"))
checker_deltas = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker_deltas)


class Kinds(unittest.TestCase):
    def test_each_checker_class_is_named(self):
        for path, want in (
            ("crates/sim/src/forcing.rs", "judge"),
            ("crates/sim/src/oracle/levels.rs", "judge"),
            ("crates/sim/src/reach.rs", "judge"),
            ("crates/sim/src/store.rs", "judge"),
            ("crates/sim/src/clock.rs", "judge"),
            ("crates/sim/src/run.rs", "judge"),
            ("crates/sim/src/run/remote_s3.rs", "judge"),
            ("crates/sim/src/run/tail.rs", "judge"),
            ("crates/sim/src/run/tests.rs", "scenario"),
            ("crates/sim/src/run/tests/torn_replace.rs", "scenario"),
            ("docs/planted-bugs/entries/x.md", "plant"),
            ("docs/planted-bugs/x.patch", "plant"),
            ("crates/sim/src/scenario/outage.rs", "scenario"),
            ("crates/sim/tests/sim/late.rs", "scenario"),
        ):
            self.assertEqual(checker_deltas.kind(path), want, path)

    def test_engine_files_are_not_checkers(self):
        for path in ("crates/core/src/reach.rs", "crates/sim/src/storefront.rs", "README.md"):
            self.assertIsNone(checker_deltas.kind(path), path)


class Removed(unittest.TestCase):
    def test_a_removed_function_is_named_and_an_added_one_is_not(self):
        diff = "-fn gone() {\n+fn new() {\n- pub async fn also_gone()\n-    let x = 1;\n"
        self.assertEqual(checker_deltas.removed_fns(diff), ["gone", "also_gone"])


if __name__ == "__main__":
    unittest.main()
