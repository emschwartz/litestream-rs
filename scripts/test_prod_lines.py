#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""prod-lines counts what a release build compiles: fake trees, no build.

    python3 scripts/test_prod_lines.py
"""

import importlib.util
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("prod_lines", Path(__file__).with_name("prod-lines.py"))
prod_lines = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(prod_lines)


def code_lines(files: dict[str, str]) -> int:
    """The production code lines of a crate made of `files`, by their names under src."""
    with tempfile.TemporaryDirectory() as tmp:
        for name, text in files.items():
            path = Path(tmp, "crates", "core", "src", name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        return prod_lines.count_tree(Path(tmp), base=True)["core"][0]


class ModulesIncludedByPath(unittest.TestCase):
    def test_a_test_module_is_left_out_whichever_attribute_comes_first(self):
        cfg, by_path = "#[cfg(test)]", '#[path = "identity/tests/walk.rs"]'
        for attributes in ((cfg, by_path), (by_path, cfg)):
            files = {
                "identity.rs": "\n".join(["pub fn f() {}", *attributes, "mod walk;", ""]),
                "identity/tests/walk.rs": "fn walk() {}\nfn again() {}\n",
            }
            self.assertEqual(code_lines(files), 1, attributes)

    def test_an_attribute_above_the_cfg_of_a_test_item_is_left_out(self):
        files = {"lib.rs": "pub fn f() {}\n#[must_use]\n#[cfg(test)]\nfn t() -> u8 {\n    1\n}\n"}
        self.assertEqual(code_lines(files), 1)

    def test_a_shipped_module_is_counted(self):
        files = {
            "identity.rs": 'pub fn f() {}\n#[path = "identity/shipped.rs"]\nmod walk;\n',
            "identity/shipped.rs": "fn walk() {}\n",
        }
        self.assertEqual(code_lines(files), 4)


if __name__ == "__main__":
    unittest.main()
