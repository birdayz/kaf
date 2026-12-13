#!/usr/bin/env python3
"""Tests of the parsing guards of check-readme.py: python3 scripts/test_check_readme.py"""
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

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

    def test_local_setup_isolates_both_guides_from_existing_connections(self):
        overrides = ["KAF_BROKERS", "KAF_CLUSTER", "KAF_VIA", "KAF_SCHEMA_REGISTRY", "KAF_KUBECTL_PLUGIN"]
        for path in [HERE.parent / "README.md", HERE.parent / "docs/user-guide.md"]:
            with self.subTest(path=path), tempfile.TemporaryDirectory() as d:
                before_write = path.read_text().split("$ kaf topic create", 1)[0]
                setup = before_write.rsplit("```sh\n", 1)[1].split("```", 1)[0]
                env = dict(PATH=os.environ["PATH"], TMPDIR=d, KAF_CONFIG="saved")
                env.update(dict.fromkeys(overrides, "other"))
                variables = subprocess.check_output(["bash", "-ec", setup + "\nprintenv"],
                                                      cwd=d, env=env, text=True)
                exported = dict(line.split("=", 1) for line in variables.splitlines() if "=" in line)
                self.assertFalse(set(overrides).intersection(exported))
                config = Path(exported["KAF_CONFIG"])
                self.assertTrue(config.parent.samefile(d))
                self.assertEqual(config.read_bytes(), b"")

    def test_exact_replay_is_checked_in_the_guide(self):
        blocks, _ = cr.parse_blocks((HERE.parent / "docs/user-guide.md").read_text())
        replays = [body for flag, lang, body in blocks if flag.strip() == "replay" and lang == "console"]
        self.assertEqual(len(replays), 1)
        self.assertIn("$ kaf topic create orders-copy -p 3\n", replays[0])
        self.assertIn("$ kaf consume orders --exact -o jsonl | kaf produce orders-copy --input jsonl\n", replays[0])


class ReplayTest(unittest.TestCase):
    def test_requires_both_records_and_the_original_partitions_and_bytes(self):
        rows = [{"partition": p, "offset": 0, "value": "YQ=="} for p in (1, 0)]
        for parts, copy, expected in [(3, rows[::-1], 0), (1, rows, 1), (3, [], 1),
                                      (3, [rows[0], dict(rows[1], partition=2)], 1),
                                      (3, [rows[0], dict(rows[1], value="Yg==")], 1)]:
            with self.subTest(parts=parts, copy=copy):
                def run(cmd, **kwargs):
                    if cmd == ["kaf", "topics", "-o", "json"]:
                        out = json.dumps([{"name": "dest", "partitions": parts}])
                    else:
                        topic = cmd[2]
                        self.assertEqual(cmd, ["kaf", "consume", topic, "--exact", "-o", "jsonl"])
                        data = rows if topic == "source" else copy
                        out = "\n".join(json.dumps(dict(r, topic=topic)) for r in data)
                    return subprocess.CompletedProcess(cmd, 0, stdout=out)

                with patch.object(cr.subprocess, "run", run), patch("builtins.print"):
                    self.assertEqual(cr.check_replay({"HOME": "."}, "source", "dest"), expected)


class ScriptTest(unittest.TestCase):
    def run_script(self, text, **env):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "R.md"
            f.write_text(text)
            e = {k: v for k, v in os.environ.items() if not k.startswith("KAF") and k != "CI"}
            e.update(KAF_TEST_BROKERS="localhost:1", KAF="/bin/true")
            e.update(env)
            return subprocess.run([sys.executable, str(HERE / "check-readme.py"), str(f)],
                                  env=e, capture_output=True, text=True)

    def test_invalid_override_aborts_before_running_examples(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "kaf"
            for _ in range(2):
                p = self.run_script(GOOD, KAF=str(path))
                self.assertEqual(p.returncode, 1)
                self.assertIn("no executable", p.stderr)
                self.assertNotIn("Checking", p.stdout)
                path.touch()

    def test_pipeline_failure_is_not_hidden_by_a_successful_producer(self):
        p = self.run_script("<!-- check -->\n```console\n$ false | kaf produce orders\n```\n")
        self.assertEqual(p.returncode, 1)
        self.assertIn("FAIL (exit 1)", p.stdout)

    def test_guide_downloads_only_the_requested_files_from_this_revision(self):
        blocks, _ = cr.parse_blocks((HERE.parent / "docs/user-guide.md").read_text())
        setup, = [body for flag, lang, body in blocks if flag.strip() == "sr" and lang == "sh"]
        for body, expected in [(setup, 0), (setup.replace("examples/schemas", "schemas"), 1),
                               (setup.replace(" customer.json", ""), 1)]:
            doc = ("<!-- check sr -->\n```sh\n" + body + "```\n<!-- check sr -->\n```console\n"
                   "$ test -s refund.proto && test -s payment.avsc && test -s customer.json\n```\n")
            p = self.run_script(doc, KAF_TEST_SCHEMA_REGISTRY="http://localhost:1")
            self.assertEqual(p.returncode, expected, p.stdout + p.stderr)

    def test_default_documents_run_independently_and_either_can_fail(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "scripts").mkdir()
            (root / "docs").mkdir()
            script = root / "scripts/check-readme.py"
            shutil.copyfile(HERE / script.name, script)
            log = root / "calls"
            kaf = root / "stub"
            kaf.write_text('#!/bin/sh\ntest . -ef "$HOME" || exit 1\necho "$HOME $*" >> "$CALLS"\n')
            kaf.chmod(0o755)
            env = dict(PATH=f"{root}:{os.environ['PATH']}", KAF_TEST_BROKERS="localhost:1", KAF=kaf.name, CALLS=str(log))
            env["KAF_TEST_SCHEMA_REGISTRY"] = "http://localhost:1"
            for broken in (None, "README.md", "docs/user-guide.md"):
                with self.subTest(broken=broken):
                    log.write_text("")
                    for doc in ("README.md", "docs/user-guide.md"):
                        output = "unexpected\n" if doc == broken else ""
                        (root / doc).write_text("<!-- check -->\n```console\n$ kaf topic create demo-orders\n"
                                                + output + "$ kaf topic create orders-copy -p 3\n"
                                                "$ kaf consume orders --exact -o jsonl | kaf produce orders-copy --input jsonl\n```\n"
                                                "<!-- check yaml -->\n```yaml\nclusters: []\n```\n"
                                                "<!-- check sr -->\n```console\n"
                                                "$ test ! -e scripts\n"
                                                "$ kaf produce refunds --value-schema-file refund.proto --register\n"
                                                "$ kaf produce customers --value-schema-file customer.json --register\n```\n")
                    p = subprocess.run([sys.executable, str(script)], env=env, capture_output=True, text=True)
                    self.assertEqual(p.returncode, int(broken is not None), p.stdout + p.stderr)
                    for doc in ("README.md", "user-guide.md"):
                        self.assertIn(f"{doc}: ran 3", p.stdout)
                    calls = log.read_text().splitlines()
                    creates = [line.split(" topic create ") for line in calls if line.endswith("-demo-orders") and " topic create " in line]
                    self.assertEqual(len(creates), 2)
                    self.assertNotEqual(creates[0][0], creates[1][0])
                    self.assertNotEqual(creates[0][1], creates[1][1])
                    for home, topic in creates:
                        self.assertRegex(topic, r"^docs-readme-\d+-demo-orders$")
                        prefix = topic.removesuffix("-demo-orders")
                        self.assertIn(f"{home} --config {home}/check.yaml config view", calls)
                        self.assertIn(f"{home} topic create {prefix}-orders-copy -p 3", calls)
                        self.assertIn(f"{home} consume {prefix}-orders --exact -o jsonl", calls)
                        self.assertIn(f"{home} produce {prefix}-orders-copy --input jsonl", calls)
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
