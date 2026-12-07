#!/usr/bin/env python3
"""The long tier's reach gate can fail: fake shards, no build, no swarm.

    python3 scripts/test_long_reach_gate.py
"""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("gate", Path(__file__).with_name("long-reach-gate.py"))
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)

KEYS = ["depth.txid_past_1000", "depth.level_3"]


def shard(runs: int, **reached: int) -> dict:
    reach = {"depth.runs": runs, **{key: reached.get(key.replace("depth.", ""), 0) for key in KEYS}}
    return {"depth": {"required": KEYS, "min_runs": 40}, "reach": reach}


class LongReachGate(unittest.TestCase):
    def test_every_key_reached_over_enough_runs_passes(self):
        ok, _ = gate.judge([shard(25, txid_past_1000=1, level_3=0), shard(25, level_3=2)])
        self.assertTrue(ok)

    def test_a_key_no_shard_reached_fails_and_is_named(self):
        ok, lines = gate.judge([shard(25, txid_past_1000=9), shard(25, txid_past_1000=3)])
        self.assertFalse(ok)
        self.assertTrue(any("depth.level_3" in line and "UNREACHED" in line for line in lines))

    def test_too_few_runs_fail_even_when_every_key_is_reached(self):
        ok, lines = gate.judge([shard(10, txid_past_1000=5, level_3=5)])
        self.assertFalse(ok)
        self.assertTrue(any("too few runs" in line for line in lines))

    def test_no_reports_or_a_report_without_the_gate_fails(self):
        self.assertFalse(gate.judge([])[0])
        self.assertFalse(gate.judge([{"reach": {}}])[0])

    def test_a_missing_key_counts_as_zero(self):
        report = shard(50, txid_past_1000=1, level_3=1)
        del report["reach"]["depth.level_3"]
        self.assertFalse(gate.judge([report])[0])

    def test_main_reads_files_below_the_directory_and_sets_the_exit_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(gate.main(["g", tmp]), 2)
            for i, report in enumerate([shard(25, txid_past_1000=1), shard(25, level_3=1)]):
                folder = Path(tmp, f"sim-reach-long-{i}")
                folder.mkdir()
                folder.joinpath("sim-reach-long.json").write_text(json.dumps(report))
            self.assertEqual(gate.main(["g", tmp]), 0)
            Path(tmp, "sim-reach-long-1", "sim-reach-long.json").write_text(json.dumps(shard(25)))
            self.assertEqual(gate.main(["g", tmp]), 1)


if __name__ == "__main__":
    unittest.main()
