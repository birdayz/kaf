#!/usr/bin/env python3
"""Tests of the parsing guards of check-readme.py: python3 scripts/test_check_readme.py"""
import importlib.util
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("check_readme", HERE / "check-readme.py")
cr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cr)

GOOD = "<!-- check -->\n```console\n$ kaf nodes\n```\n<!-- check yaml -->\n```yaml\na: 1\n```\n"


class ParseTest(unittest.TestCase):
    def test_counts_match_for_wellformed_blocks(self):
        blocks, markers = cr.parse_blocks(GOOD)
        self.assertEqual((len(blocks), markers), (2, 2))

    def test_blank_line_after_marker_is_detected(self):
        blocks, markers = cr.parse_blocks(GOOD.replace("-->\n```console", "-->\n\n```console"))
        self.assertNotEqual(len(blocks), markers)

    def test_crlf_is_parsed(self):
        blocks, markers = cr.parse_blocks(GOOD.replace("\n", "\r\n"))
        self.assertEqual((len(blocks), markers), (2, 2))


class ScriptTest(unittest.TestCase):
    def run_script(self, text, **env):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "R.md"
            f.write_text(text)
            e = {k: v for k, v in os.environ.items() if not k.startswith("KAF") and k != "CI"}
            e.update(KAF_TEST_BROKERS="localhost:1", KAF="/bin/true", **env)
            return subprocess.run([sys.executable, str(HERE / "check-readme.py"), str(f)],
                                  env=e, capture_output=True, text=True)

    def test_mismatched_markers_fail(self):
        p = self.run_script(GOOD.replace("-->\n```console", "-->\n\n```console"))
        self.assertEqual(p.returncode, 1)
        self.assertIn("markers", p.stderr)

    def test_no_example_fails(self):
        p = self.run_script("# nothing\n")
        self.assertEqual(p.returncode, 1)
        self.assertIn("no example ran", p.stderr)

    def test_commandless_block_fails(self):
        p = self.run_script(GOOD.replace("$ kaf nodes", "kaf nodes"))
        self.assertEqual(p.returncode, 1)
        self.assertIn("no '$ ' command", p.stderr)

    def test_sr_skip_fails_under_ci(self):
        # A second, runnable block keeps the "no example ran" failure out of the picture:
        # only the registry requirement can make this run fail.
        text = ("<!-- check run -->\n```console\n$ kaf nodes\n```\n"
                "<!-- check sr -->\n```console\n$ kaf nodes\n```\n")
        p = self.run_script(text, CI="true")
        self.assertEqual(p.returncode, 1)
        self.assertIn("an 'sr' example needs KAF_TEST_SCHEMA_REGISTRY", p.stdout)
        # Without CI the same README only skips the sr block and passes.
        p = self.run_script(text)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("1 skipped", p.stdout)


if __name__ == "__main__":
    unittest.main()
