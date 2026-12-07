"""Tests for sim_classify.py: python3 scripts/test_sim_classify.py"""

import importlib.util
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("sim_classify", Path(__file__).with_name("sim_classify.py"))
sim_classify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sim_classify)


class Labels(unittest.TestCase):
    def test_a_replay_that_now_passes_is_a_regression(self):
        self.assertEqual(sim_classify.label(0), "regression")

    def test_a_replay_that_fails_again_is_latent(self):
        self.assertEqual(sim_classify.label(100), "latent")

    def test_anything_else_is_unknown(self):
        for code in (None, 1, 101, 124, -9):
            self.assertEqual(sim_classify.label(code), "unknown", code)


class Commands(unittest.TestCase):
    def test_commands_keep_order_and_drop_repeats_and_blanks(self):
        with tempfile.TemporaryDirectory() as dir:
            a, b = Path(dir, "a"), Path(dir, "b")
            a.write_text("just sim-replay 0x1 300\n\nLSR_SIM_SWARM=1 just sim-replay 0x2 300\n")
            b.write_text("just sim-replay 0x1 300\n  just sim-replay 0x3 5000  \n")
            self.assertEqual(
                sim_classify.commands([a, b]),
                ["just sim-replay 0x1 300", "LSR_SIM_SWARM=1 just sim-replay 0x2 300", "just sim-replay 0x3 5000"],
            )


class Report(unittest.TestCase):
    def test_regressions_name_the_commits_to_bisect_and_latents_do_not(self):
        rows = [("just sim-replay 0x1 300", "latent")]
        self.assertNotIn("between", sim_classify.report(rows, "a" * 40, "b" * 40, ["c1 fix"]))
        rows.append(("just sim-replay 0x2 300", "regression"))
        text = sim_classify.report(rows, "a" * 40, "b" * 40, ["c1 fix"])
        self.assertIn("| regression | `just sim-replay 0x2 300` |", text)
        self.assertIn("- c1 fix", text)


if __name__ == "__main__":
    unittest.main()
