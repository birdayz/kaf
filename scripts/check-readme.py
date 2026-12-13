#!/usr/bin/env python3
"""Run the README and user guide examples against a real broker and compare their output.

Marked examples are fenced ```console blocks preceded by an HTML comment:

  <!-- check -->        run the commands ("$ cmd" lines) and compare the output
  <!-- check run -->    run the commands, only require exit status 0
  <!-- check sr -->     console: registry commands (KAF_TEST_SCHEMA_REGISTRY)
                        sh: offline schema download loop without prompts
  <!-- check replay --> compare the exact records in orders and orders-copy after the pipeline
  <!-- check yaml -->   a ```yaml block: must load as a kaf config (kaf config view)

Everything else in the block is the expected output. The comparison ignores differences in
white space; a line with "…" matches any text at that place, a line that is only "…" matches
any number of lines. Names the examples share with real clusters (orders, payments, ...) are
rewritten to unique names (docs-readme-<nanos>-orders) that kaf-testkit can sweep. Resources are deleted
at the end. Each run uses a temporary HOME and working directory, outside the checkout.

Usage: KAF_TEST_BROKERS=localhost:9092 [KAF_TEST_SCHEMA_REGISTRY=http://localhost:8081] \
       [KAF=target/debug/kaf] scripts/check-readme.py [FILE.md]
Pass a file to check it instead of the two default documents.
Without KAF_TEST_BROKERS the script says so and exits 0 (like the integration tests).
It fails when no example ran, when the number of "<!-- check" markers differs from the number
of blocks it parsed, and, with CI set, when an "sr" example would be skipped.
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SUBJECTS = ["orders-value", "payments-value", "refunds-value", "customers-value"]
SHARED = ["demo-orders", "big-orders", "orders-copy", "orders", "payments", "refunds", "customers", "billing", *SUBJECTS]


def main() -> int:
    brokers = os.environ.get("KAF_TEST_BROKERS")
    if not brokers:
        print("check-readme: KAF_TEST_BROKERS is not set, skipping")
        return 0
    registry = os.environ.get("KAF_TEST_SCHEMA_REGISTRY")
    override = os.environ.get("KAF")
    kaf = shutil.which(override or "kaf")
    if not kaf and not override:
        kaf = shutil.which(str(ROOT / "target/debug/kaf")) or shutil.which(str(ROOT / "target/release/kaf"))
    if not kaf:
        print(f"check-readme: no executable {override or 'kaf'} (set KAF=...)", file=sys.stderr)
        return 1
    kaf = str(Path(kaf).resolve(strict=True))

    # Each document starts with a fresh cluster namespace and empty config.
    files = [Path(sys.argv[1])] if len(sys.argv) > 1 else [ROOT / "README.md", ROOT / "docs/user-guide.md"]
    return max(check(path, kaf, brokers, registry) for path in files)


def check(readme: Path, kaf: str, brokers: str, registry) -> int:
    print(f"Checking {readme.name}", flush=True)
    text = readme.read_text()
    blocks, markers = parse_blocks(text)
    failures = ran = skipped = 0
    if markers != len(blocks):
        print(f"{readme.name}: {markers} '<!-- check' markers but {len(blocks)} blocks parsed; "
              "a marker must be directly followed by its fence", file=sys.stderr)
        return 1

    prefix = f"docs-readme-{time.time_ns()}"
    name_re = re.compile(r"(?<![\w.-])(" + "|".join(SHARED) + r")(?![\w-])")
    rename = lambda s: name_re.sub(lambda m: f"{prefix}-{m.group(1)}", s)

    home = tempfile.mkdtemp(prefix="check-readme-")
    bindir = Path(home) / "bin"
    bindir.mkdir()
    # Even when KAF points to kubectl-kaf, never trigger plugin discovery
    # via argv[0]. Use this same name for checks and cleanup as for examples.
    link = bindir / "kaf"
    link.symlink_to(kaf)
    kaf = str(link)
    # All checks run in home. Its absolute path can contain a PATH separator.
    env = dict(os.environ, HOME=home, PATH=f"./bin:{os.environ['PATH']}", NO_COLOR="1", TERM="dumb")
    for var in ("KAF_CONFIG", "KAF_CLUSTER", "KAF_BROKERS", "KAF_SCHEMA_REGISTRY", "KAF_VIA", "KAF_KUBECTL_PLUGIN"):
        env.pop(var, None)
    if brokers != "localhost:9092":  # zero config means localhost:9092; anything else is passed in
        env["KAF_BROKERS"] = brokers
    # Only the examples marked "sr" see the registry, so that other output does not depend on it.
    sr_env = dict(env, KAF_SCHEMA_REGISTRY=registry) if registry else env

    require_sr = bool(os.environ.get("CI"))
    try:
        for flag, lang, body in blocks:
            flag = flag.strip()
            if flag == "sr" and not registry:
                if require_sr:
                    failures += 1
                    print("FAIL: an 'sr' example needs KAF_TEST_SCHEMA_REGISTRY (CI is set)")
                    continue
                skipped += 1
                continue
            ran += 1
            if lang == "sh" and flag == "sr":
                failures += check_downloads(body, env)
                continue
            if lang == "yaml":
                cfg = Path(home) / "check.yaml"
                cfg.write_text(body)
                p = subprocess.run([kaf, "--config", str(cfg), "config", "view"], env=env,
                                   capture_output=True, text=True, cwd=home)
                if p.returncode != 0:
                    failures += 1
                    print(f"FAIL yaml block:\n{body}\n{p.stderr}")
                continue
            failures += run_console(body, flag, sr_env if flag == "sr" else env, rename)
            if flag == "replay":
                failures += check_replay(env, rename("orders"), rename("orders-copy"))
    finally:
        try:
            cleanup(kaf, sr_env, prefix, registry)
        finally:
            shutil.rmtree(home, ignore_errors=True)
    print(f"{readme.name}: ran {ran}, {skipped} skipped (no registry), {failures} failed")
    if ran == 0:
        print(f"{readme.name}: no example ran", file=sys.stderr)
        return 1
    return 1 if failures else 0


def parse_blocks(text):
    """(blocks, number of markers); a block is (flag, language, body)."""
    text = text.replace("\r\n", "\n")
    blocks = re.findall(r"<!-- check( run| sr| replay| yaml)? -->\n```(console|sh|yaml)\n(.*?)```", text, re.S)
    return blocks, len(re.findall(r"<!-- check\b", text))


def check_downloads(body, env) -> int:
    # Run the guide's loop offline. Only documented URLs map to this revision's files.
    shim = r'''
    curl() {
        local file=${2##*/}
        [[ $# == 2 && $1 == -fsSLO && $2 == "https://raw.githubusercontent.com/birdayz/kaf/master/examples/schemas/$file" ]] || return 1
        cp "$SCHEMAS/$file" .
    }
    '''
    verify = '\n[[ $(printenv KAF_SCHEMA_REGISTRY) == http://localhost:18081 ]]'
    p = subprocess.run(["bash", "-p", "-euc", shim + body + verify], cwd=env["HOME"],
                       env=dict(env, SCHEMAS=str(ROOT / "examples/schemas")), stdin=subprocess.DEVNULL)
    if p.returncode != 0:
        print("FAIL: schema downloads or registry setup")
        return 1
    return 0


def check_replay(env, source, destination) -> int:
    def run(*args):
        return subprocess.run(["kaf", *args], env=env, cwd=env["HOME"], check=True,
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True).stdout

    def records(topic):
        rows = [json.loads(line) for line in run("consume", topic, "--exact", "-o", "jsonl").splitlines()]
        if len(rows) != 2 or any(row.pop("topic") != topic for row in rows):
            raise ValueError(f"expected two records from {topic}")
        return sorted(rows, key=lambda row: (row["partition"], row["offset"]))

    try:
        topics = json.loads(run("topics", "-o", "json"))
        if not any(t["name"] == destination and t["partitions"] == 3 for t in topics):
            raise ValueError(f"expected three partitions on {destination}")
        if records(source) != records(destination):
            raise ValueError(f"records in {destination} differ from {source}")
    except (subprocess.CalledProcessError, ValueError, KeyError) as e:
        print(f"FAIL: exact replay: {e}")
        return 1
    return 0


def connection_example(cmd, expected, brokers):
    """Adapt the single-broker guide to the test cluster's bootstrap addresses."""
    if cmd == "kaf config add-cluster local -b localhost:9092":
        # The explicit address overrides the environment. Keep it a single argument.
        cmd = 'kaf config add-cluster local -b "$KAF_BROKERS"'
    elif cmd == "kaf config get-clusters":
        expected = [line.replace("localhost:9092", brokers) for line in expected]
    elif cmd == "kaf -c local doctor":
        # doctor repeats the bootstrap checks per address. The broker may
        # advertise a different address from any of its bootstrap aliases.
        rows = [i for i, line in enumerate(expected) if line.split()[2:3] == ["localhost:9092"]]
        if rows:
            start, end = rows[0], rows[-1] + 1
            probes = [line.replace("localhost:9092", address)
                      for address in brokers.split(",") for line in expected[start:end]]
            expected = expected[:start] + probes + expected[end:]
        expected = [line.replace("reachable: localhost:9092", "reachable: …") for line in expected]
    return cmd, expected


def run_console(body, flag, env, rename) -> int:
    cmds = []  # (command, expected lines)
    for line in body.splitlines():
        if line.startswith("$ "):
            cmds.append((rename(line[2:]), []))
        elif cmds:
            cmds[-1][1].append(rename(line))
    if not cmds:
        print("FAIL: no '$ ' command in a marked console block", file=sys.stderr)
        return 1
    bad = 0
    for cmd, expected in cmds:
        if "KAF_BROKERS" in env:
            cmd, expected = connection_example(cmd, expected, env["KAF_BROKERS"])
        # This offline example prints the client's launch arguments. A test-only
        # broker override would add -b to the example's generated config.
        run_env = env
        if cmd == "kaf mcp install claude-code --print":
            run_env = {k: v for k, v in env.items() if k != "KAF_BROKERS"}
        # -p ignores BASH_ENV and inherited functions that could change the broker.
        p = subprocess.run(["bash", "-p", "-o", "pipefail", "-c", cmd], env=run_env, capture_output=True, text=True,
                           cwd=env["HOME"], stdin=subprocess.DEVNULL)
        actual = (p.stdout + p.stderr).splitlines()
        if p.returncode != 0:
            bad += 1
            print(f"FAIL (exit {p.returncode}): {cmd}\n" + "\n".join(actual))
        elif flag != "run" and not matches(expected, actual):
            bad += 1
            print(f"FAIL (output differs): {cmd}\n--- expected\n" + "\n".join(expected)
                  + "\n--- actual\n" + "\n".join(actual))
    return bad


def norm(s: str) -> str:
    return " ".join(s.split())


def matches(expected, actual) -> bool:
    exp = [norm(e) for e in expected if e.strip()]
    act = [norm(a) for a in actual if a.strip()]
    pats = []
    for e in exp:
        if e == "…":
            pats.append(None)
        else:
            pats.append(re.compile("^" + ".*".join(re.escape(x) for x in e.split("…")) + "$"))
    memo = {}

    def go(i, j):
        if (i, j) in memo:
            return memo[(i, j)]
        if i == len(pats):
            r = j == len(act)
        elif pats[i] is None:
            r = go(i + 1, j) or (j < len(act) and go(i, j + 1))
        else:
            r = j < len(act) and pats[i].match(act[j]) is not None and go(i + 1, j + 1)
        memo[(i, j)] = r
        return r

    return go(0, 0)


def cleanup(kaf, env, prefix, registry) -> None:
    def run(*args):
        subprocess.run([kaf, *args], env=env, cwd=env["HOME"], capture_output=True, stdin=subprocess.DEVNULL)

    run("topic", "delete", f"{prefix}-*", "-y")
    groups = subprocess.run([kaf, "groups", "-o", "name"], env=env, cwd=env["HOME"], capture_output=True, text=True,
                            stdin=subprocess.DEVNULL).stdout.split()
    for group in groups:
        if group.startswith(prefix + "-"):
            run("group", "delete", group, "-y")
    if registry:
        for name in SUBJECTS:
            subject = f"{prefix}-{name}"
            run("schema", "delete", subject, "-y")
            run("schema", "delete", subject, "--permanent", "-y")


if __name__ == "__main__":
    sys.exit(main())
