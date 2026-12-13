#!/usr/bin/env python3
"""Tests of the parsing guards of check-readme.py: python3 scripts/test_check_readme.py"""
import importlib.util
import os
import shutil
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

    def test_default_documents_run_independently_and_either_can_fail(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "scripts").mkdir()
            (root / "docs").mkdir()
            (root / "examples/schemas").mkdir(parents=True)
            (root / "examples/schemas/refund.proto").write_text("example")
            script = root / "scripts/check-readme.py"
            shutil.copyfile(HERE / script.name, script)
            log = root / "calls"
            kaf = root / "stub"
            kaf.write_text('#!/bin/sh\necho "$HOME $*" >> "$CALLS"\n')
            kaf.chmod(0o755)
            env = dict(PATH=os.environ["PATH"], KAF_TEST_BROKERS="localhost:1", KAF=str(kaf), CALLS=str(log))
            env["KAF_TEST_SCHEMA_REGISTRY"] = "http://localhost:1"
            for broken in (None, "README.md", "docs/user-guide.md"):
                with self.subTest(broken=broken):
                    log.write_text("")
                    for doc in ("README.md", "docs/user-guide.md"):
                        output = "unexpected\n" if doc == broken else ""
                        (root / doc).write_text("<!-- check -->\n```console\n$ kaf topic create demo-orders\n"
                                                + output + "```\n"
                                                "<!-- check sr -->\n```console\n"
                                                '$ test ! -e scripts && test "$(cat refund.proto)" = example\n'
                                                "$ kaf produce refunds --value-schema-file refund.proto --register\n"
                                                "$ kaf produce customers --value-schema-file customer.json --register\n```\n")
                    p = subprocess.run([sys.executable, str(script)], env=env, capture_output=True, text=True)
                    self.assertEqual(p.returncode, int(broken is not None), p.stdout + p.stderr)
                    for doc in ("README.md", "user-guide.md"):
                        self.assertIn(f"{doc}: ran 2", p.stdout)
                    calls = log.read_text().splitlines()
                    creates = [line.split(" topic create ") for line in calls if " topic create " in line]
                    self.assertEqual(len(creates), 2)
                    self.assertNotEqual(creates[0][0], creates[1][0])
                    self.assertNotEqual(creates[0][1], creates[1][1])
                    for home, topic in creates:
                        self.assertRegex(topic, r"^docs-readme-\d+-demo-orders$")
                        prefix = topic.removesuffix("-demo-orders")
                        self.assertIn(f"{home} topic delete {prefix}-* -y", calls)
                        for name, file in [("refunds", "refund.proto"), ("customers", "customer.json")]:
                            self.assertIn(f"{home} produce {prefix}-{name} --value-schema-file {file} --register", calls)
                            delete = f"{home} schema delete {prefix}-{name}-value"
                            self.assertIn(f"{delete} -y", calls)
                            self.assertIn(f"{delete} --permanent -y", calls)
                        self.assertFalse(Path(home).exists())

    def test_mismatched_markers_fail(self):
        p = self.run_script(GOOD.replace("-->\n```console", "-->\n\n```console"))
        self.assertEqual(p.returncode, 1)
        self.assertIn("R.md:", p.stderr)
        self.assertIn("markers", p.stderr)

    def test_no_example_fails(self):
        p = self.run_script("# nothing\n")
        self.assertEqual(p.returncode, 1)
        self.assertIn("R.md: no example ran", p.stderr)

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
