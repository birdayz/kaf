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
                env = dict(PATH=os.environ["PATH"], TMPDIR=d)
                env.update(dict.fromkeys(overrides, "other"))
                for inherited in [env, dict(env, KAF_CONFIG="saved")]:
                    variables = subprocess.check_output(["bash", "-c", setup + "\nprintenv"],
                                                        cwd=d, env=inherited, text=True)
                    exported = dict(line.split("=", 1) for line in variables.splitlines() if "=" in line)
                    self.assertFalse(set(overrides).intersection(exported))
                    config = Path(exported["KAF_CONFIG"])
                    self.assertTrue(config.parent.samefile(d))
                    self.assertEqual(config.read_bytes(), b"")
                # No implicit errexit: a failed setup must stop before any writes.
                failed = subprocess.run(["bash", "-c", "mktemp() { return 1; }\n" + setup + "\necho continued"],
                                        cwd=d, env=env, capture_output=True)
                self.assertNotEqual(failed.returncode, 0)
                self.assertEqual(failed.stdout, b"")

    def test_exact_replay_is_checked_in_the_guide(self):
        blocks, _ = cr.parse_blocks((HERE.parent / "docs/user-guide.md").read_text())
        replays = [body for flag, lang, body in blocks if flag.strip() == "replay" and lang == "console"]
        self.assertEqual(len(replays), 1)
        self.assertIn("$ kaf topic create orders-copy -p 3\n", replays[0])
        self.assertIn("$ kaf consume orders --read-committed --exact -o jsonl | kaf produce orders-copy --input jsonl\n", replays[0])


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
    def run_script(self, text, script=HERE / "check-readme.py", **env):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "R.md"
            f.write_text(text)
            e = {k: v for k, v in os.environ.items() if not k.startswith("KAF") and k != "CI"}
            e.update(KAF_TEST_BROKERS="localhost:1", KAF="/bin/true")
            e.update(env)
            return subprocess.run([sys.executable, str(script), str(f)],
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

    def test_examples_and_cleanup_use_the_same_executable_and_connection(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "tools/build").mkdir(parents=True)
            (root / "current").symlink_to(root / "tools/build")
            (root / "tools/bin").mkdir()
            alias = root / "tools/bin/kubectl-kaf"
            alias.write_text('''#!/bin/sh
printf '%s %s %s %s\\n' "${0##*/}" "${KAF_KUBECTL_PLUGIN-unset}" "${KAF_BROKERS-unset}" "$*" >> "$CALLS"
''')
            alias.chmod(0o755)
            setup = root / "startup"
            setup.write_text("export KAF_BROKERS=wrong:9092\n")
            calls = root / "calls"
            tmp = root / "ci:1"
            tmp.mkdir()
            (root / "kaf").symlink_to("/bin/false")
            for target, want in [("localhost:9092", "unset"), ("test:9092", "test:9092")]:
                calls.write_text("")
                p = self.run_script(GOOD, KAF=str(root / "current/../bin/kubectl-kaf"), CALLS=str(calls),
                                    TMPDIR=str(tmp), PATH=f"{root}:{os.environ['PATH']}",
                                    KAF_TEST_BROKERS=target, BASH_ENV=str(setup), KAF_KUBECTL_PLUGIN="1",
                                    KAF_BROKERS="inherited:9092", **{"BASH_FUNC_kaf%%": "() { exit 1; }"})
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                lines = calls.read_text().splitlines()
                self.assertEqual(len(lines), 4, lines)
                self.assertEqual(lines[0], f"kaf unset {want} nodes")
                for line, cmd in zip(lines[1:], ["--config", "topic delete", "groups -o name"]):
                    self.assertTrue(line.startswith(f"kaf unset {want} {cmd}"), line)

    def test_config_example_uses_the_test_broker_for_setup_and_doctor(self):
        blocks, _ = cr.parse_blocks((HERE.parent / "docs/user-guide.md").read_text())
        setup, = [body for _, _, body in blocks if "$ kaf config add-cluster" in body]
        mcp, = [body for _, _, body in blocks if "$ kaf mcp install" in body]
        with tempfile.TemporaryDirectory() as d:
            stub = Path(d) / "stub"
            stub.write_text(r'''#!/bin/sh
case "$1 $2" in
    "config add-cluster")
        [ "$#" = 5 ] && [ "$3" = local ] && [ "$4" = -b ] && [ "$5" = "$TARGETS" ] || exit 1
        echo 'Added cluster "local" and made it current.'
        echo '✓ Connected in 1ms: 1 broker, 2 topics' ;;
    "config get-clusters")
        echo 'CURRENT NAME BROKERS AUTH PROVIDER'
        echo "* local $TARGETS - -" ;;
    "-c local")
        [ "$3" = doctor ] && [ "$KAF_BROKERS" = "$TARGETS" ] || exit 1
        cat "$DOCTOR" ;;
    "mcp install")
        [ "$*" = "mcp install claude-code --print" ] && [ -z "$KAF_BROKERS" ] || exit 1
        cat "$MCP" ;;
esac
''')
            stub.chmod(0o755)
            printed = Path(d) / "mcp"
            printed.write_text(mcp.split("\n", 1)[1].replace("…", "/bin/kaf"))
            doc = "".join("<!-- check -->\n```console\n" + block + "```\n" for block in (setup, mcp))
            doctor = Path(d) / "doctor"
            first, second = "test:29094", "127.0.0.1:29094"
            # Include a literal shell metacharacter and a space in a stub-only
            # target so removing the quotes around the override fails the test.
            unusual = "$USER test:29094"
            for targets, probes, expected in [([first], [first], 0), ([unusual], [unusual], 0),
                                              ([first, second], [first, second], 0),
                                              ([first, second], [first], 1),
                                              ([first, second], [first, "other:9092"], 1)]:
                rows = ["STATUS CHECK TARGET MS SUMMARY HINT", "ok config - 1 PLAINTEXT · no authentication -"]
                for target in probes:
                    rows.extend([f"ok dns {target} 0 127.0.0.1 -", f"ok tcp {target} 1 connected to 127.0.0.1 -",
                                 f"skip tls {target} - not used (PLAINTEXT) -", f"ok api_versions {target} 1 Kafka -",
                                 f"skip sasl_handshake {target} - not used (PLAINTEXT) -"])
                rows.extend(["ok metadata - 1 1 broker · controller 1 · cluster ABC -",
                             "ok advertised_listeners - 1 1 of 1 reachable: kafka:29094 -",
                             "ok client - 1 connected; DescribeCluster lists 1 broker -",
                             "ok describe_topics - 1 2 topics visible -", "ok list_groups - 1 1 consumer group visible -"])
                doctor.write_text("\n".join(rows) + "\n")
                brokers = ",".join(targets)
                p = self.run_script(doc, KAF_TEST_BROKERS=brokers, TARGETS=brokers, KAF=str(stub),
                                    DOCTOR=str(doctor), MCP=str(printed))
                self.assertEqual(p.returncode, expected, p.stdout + p.stderr)
                if expected:
                    self.assertIn("FAIL (output differs): kaf -c local doctor", p.stdout)

    def test_cleanup_launch_failure_still_removes_home(self):
        with tempfile.TemporaryDirectory() as d:
            stub = Path(d) / "stub"
            log = Path(d) / "home"
            stub.write_text('#!/bin/sh\necho "$HOME" > "$LOG"\nrm "$HOME/bin/kaf"\n')
            stub.chmod(0o755)
            p = self.run_script(GOOD.split("<!-- check yaml")[0], KAF=str(stub), LOG=str(log))
            self.assertNotEqual(p.returncode, 0)
            self.assertIn("FileNotFoundError", p.stderr)
            self.assertFalse(Path(log.read_text().strip()).exists())

    def test_installed_binary_precedes_executable_builds_when_kaf_is_unset(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "scripts").mkdir()
            script = root / "scripts/check-readme.py"
            shutil.copyfile(HERE / script.name, script)
            (root / "bash").symlink_to(shutil.which("bash"))
            guide = root / "R.md"
            guide.write_text(GOOD)
            log = root / "calls"
            env = dict(PATH=d, KAF_TEST_BROKERS="localhost:1", CALLS=str(log))
            for binary in ["kaf", "target/debug/kaf", "target/release/kaf"]:
                path = root / binary
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(f'#!/bin/sh\necho "{binary} $*" >> "$CALLS"\n')
                path.chmod(0o755)
            for expected in ["kaf", "target/debug/kaf", "target/release/kaf"]:
                log.write_text("")
                p = subprocess.run([sys.executable, str(script), str(guide)], env=env, capture_output=True, text=True)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                calls = log.read_text().splitlines()
                self.assertEqual(len(calls), 4, calls)
                self.assertTrue(all(call.startswith(expected + " ") for call in calls), calls)
                (root / expected).chmod(0o644)

    def test_guide_replay_requires_two_records_and_successful_verification(self):
        blocks, _ = cr.parse_blocks((HERE.parent / "docs/user-guide.md").read_text())
        replay, = [body for flag, lang, body in blocks if flag.strip() == "replay" and lang == "console"]
        with tempfile.TemporaryDirectory() as d:
            kaf = Path(d) / "stub"
            kaf.write_text(r'''#!/bin/sh
case "$1" in
    topic) if [ "$2" = create ]; then echo "$3" > copy; fi ;;
    topics) printf '[{"name":"%s","partitions":3}]\n' "$(cat copy)" ;;
    consume)
        if [ "$2" = "$(cat copy)" ] && [ "$MODE" = empty ]; then exit 0; fi
        value=YQ==
        if [ "$2" = "$(cat copy)" ] && [ "$MODE" = changed ]; then value=Yg==; fi
        for i in 0 1; do printf '{"topic":"%s","partition":0,"offset":%s,"value":"%s"}\n' "$2" "$i" "$value"; done
        if [ "$2" = "$(cat copy)" ] && [ "$MODE" = failed ]; then exit 37; fi ;;
    produce) cat > /dev/null ;;
esac
''')
            kaf.chmod(0o755)
            doc = "<!-- check replay -->\n```console\n" + replay + "```\n"
            for mode in ["ok", "empty", "failed", "changed"]:
                p = self.run_script(doc, KAF=str(kaf), MODE=mode)
                self.assertEqual(p.returncode, int(mode != "ok"), p.stdout + p.stderr)
                if mode == "empty":
                    self.assertRegex(p.stdout, r"FAIL: exact replay: expected two records from docs-readme-\d+-orders-copy")
                if mode == "failed":
                    self.assertRegex(p.stdout, r"FAIL: exact replay: .*orders-copy.*exit status 37")
                if mode == "changed":
                    self.assertRegex(p.stdout, r"FAIL: exact replay: records in (docs-readme-\d+-orders)-copy differ from \1\n")
                if mode != "ok":
                    self.assertIn("1 failed", p.stdout)

    def test_pipeline_failure_is_not_hidden_by_a_successful_producer(self):
        p = self.run_script("<!-- check -->\n```console\n$ false | kaf produce orders\n```\n")
        self.assertEqual(p.returncode, 1)
        self.assertIn("FAIL (exit 1)", p.stdout)

    def test_guide_downloads_only_the_requested_files_from_this_revision(self):
        blocks, _ = cr.parse_blocks((HERE.parent / "docs/user-guide.md").read_text())
        setup, = [body for flag, lang, body in blocks if flag.strip() == "sr" and lang == "sh"]
        for body, expected in [(setup, 0), (setup.replace("examples/schemas", "schemas"), 1),
                               (setup.replace(" customer.json", ""), 1),
                               (setup.replace("localhost:18081", "wrong:8081"), 1)]:
            doc = ("<!-- check sr -->\n```sh\n" + body + "```\n<!-- check sr -->\n```console\n"
                   "$ for file in refund.proto payment.avsc customer.json; do cmp \"$FIXTURES/$file\" \"$file\" || exit 1; done\n```\n")
            with tempfile.TemporaryDirectory() as d:
                root = Path(d)
                (root / "scripts").mkdir()
                script = root / "scripts/check-readme.py"
                shutil.copyfile(HERE / script.name, script)
                fixtures = root / "examples/schemas"
                fixtures.mkdir(parents=True)
                for name in ["refund.proto", "payment.avsc", "customer.json"]:
                    (fixtures / name).write_text(f"local fixture: {name}")
                curl = root / "curl"
                curl.write_text('#!/bin/sh\ntouch "$CONTACTED"\nexit 1\n')
                curl.chmod(0o755)
                contacted = root / "contacted"
                startup = root / "startup"
                startup.write_text("exit 42\n")
                p = self.run_script(doc, script, KAF_TEST_SCHEMA_REGISTRY="http://localhost:1", BASH_ENV=str(startup),
                                    PATH=f"{root}:{os.environ['PATH']}", FIXTURES=str(fixtures), CONTACTED=str(contacted))
                self.assertFalse(contacted.exists())
            self.assertEqual(p.returncode, expected, p.stdout + p.stderr)
            if "wrong:8081" in body:
                self.assertIn("FAIL: schema downloads or registry setup", p.stdout)
                self.assertIn("1 failed", p.stdout)

    def test_default_documents_run_independently_and_either_can_fail(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "scripts").mkdir()
            (root / "docs").mkdir()
            script = root / "scripts/check-readme.py"
            shutil.copyfile(HERE / script.name, script)
            log = root / "calls"
            kaf = root / "stub"
            kaf.write_text('''#!/bin/sh
test . -ef "$HOME" || exit 1
echo "$HOME $*" >> "$CALLS"
case "$3" in *-demo-orders) echo "${3%-demo-orders}-billing" > group ;; esac
if [ "$1" = groups ]; then cat group; fi
''')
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
                                                "$ kaf consume orders --read-committed --exact -o jsonl | kaf produce orders-copy --input jsonl\n```\n"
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
                        self.assertIn(f"{home} consume {prefix}-orders --read-committed --exact -o jsonl", calls)
                        self.assertIn(f"{home} produce {prefix}-orders-copy --input jsonl", calls)
                        self.assertIn(f"{home} topic delete {prefix}-* -y", calls)
                        self.assertIn(f"{home} groups -o name", calls)
                        self.assertIn(f"{home} group delete {prefix}-billing -y", calls)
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
