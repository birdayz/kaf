"""Compare rendered manifests and exercise the release checker's failure paths."""

import copy
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import yaml


rendered, bot, tag, sums = sys.argv[1:]
checker = Path(__file__).with_name("check-krew.py")
gate = Path(__file__).with_name("krew_index.py")
manifest = yaml.safe_load(Path(rendered).read_text(encoding="utf-8"))
if manifest != yaml.safe_load(Path(bot).read_text(encoding="utf-8")):
    sys.exit("xtask and krew-release-bot rendered different manifests")


def check(path, checksums):
    return subprocess.run(
        [sys.executable, checker, path, "--release", tag, checksums],
        capture_output=True,
        text=True,
    )


for path in (rendered, bot):
    result = check(path, sums)
    if result.returncode:
        sys.exit(result.stderr or f"checker failed with exit {result.returncode}")

platforms = manifest["spec"]["platforms"]
lines = Path(sums).read_text(encoding="utf-8").splitlines()


def rejects(path, checksums, expected):
    result = check(path, checksums)
    if result.returncode != 1 or sorted(result.stderr.splitlines()) != sorted(expected):
        sys.exit(f"expected {expected!r}, got exit {result.returncode}: {result.stderr}")


def selector(platform):
    labels = platform["selector"]["matchLabels"]
    return labels["os"], labels["arch"]


def mismatch(platform):
    name = platform["uri"].rsplit("/", 1)[-1]
    return f"{selector(platform)}: checksum for {name} does not match SHA256SUMS"


with tempfile.TemporaryDirectory() as work:
    altered = Path(work) / "kaf.yaml"
    incomplete = Path(work) / "SHA256SUMS"
    output = Path(work) / "output"
    result = subprocess.run(
        [sys.executable, gate, "200", rendered],
        env=dict(os.environ, GITHUB_OUTPUT=str(output)),
        capture_output=True,
        text=True,
    )
    if result.returncode or output.read_text(encoding="utf-8") != "indexed=true\n":
        sys.exit(f"index gate rejected rendered plugin: exit {result.returncode}: {result.stderr}")

    def reject_manifest(doc, expected, checksums=sums):
        altered.write_text(yaml.safe_dump(doc), encoding="utf-8")
        rejects(altered, checksums, [expected])

    other_tag = "v0.0.0-other" if tag != "v0.0.0-other" else "v0.0.0-wrong"
    bad = copy.deepcopy(manifest)
    bad["spec"]["version"] = other_tag
    reject_manifest(bad, f"expected plugin version {tag}")
    del bad["spec"]["version"]
    reject_manifest(bad, f"expected plugin version {tag}")

    bad = copy.deepcopy(manifest)
    bad["spec"]["homepage"] += "/"
    reject_manifest(bad, "expected Plugin/kaf with homepage https://github.com/birdayz/kaf")

    bad = copy.deepcopy(manifest)
    platform = bad["spec"]["platforms"][0]
    name = platform["uri"].rsplit("/", 1)[-1]
    platform["uri"] = platform["uri"].replace(f"/download/{tag}/", f"/download/{other_tag}/")
    reject_manifest(bad, f"{selector(platform)}: expected archive {name} under {tag}, got {platform['uri']}")

    bad = copy.deepcopy(manifest)
    # Use an unshared archive so only the digest format is at issue.
    platform = next(p for p in bad["spec"]["platforms"] if selector(p) == ("linux", "amd64"))
    platform["sha256"] = "z" * 64
    name = platform["uri"].rsplit("/", 1)[-1]
    incomplete.write_text(
        "\n".join(f"{platform['sha256']}  {name}" if line.split()[1] == name else line for line in lines) + "\n",
        encoding="utf-8",
    )
    reject_manifest(bad, f"{selector(platform)}: sha256 missing or invalid", incomplete)

    bad = copy.deepcopy(manifest)
    platform = bad["spec"]["platforms"][0]
    bad["spec"]["platforms"].append(platform.copy())
    reject_manifest(bad, f"{selector(platform)}: duplicate platform entry")

    bad = copy.deepcopy(manifest)
    unsupported = copy.deepcopy(platforms[0])
    unsupported["selector"]["matchLabels"]["arch"] = "riscv64"
    bad["spec"]["platforms"].append(unsupported)
    reject_manifest(bad, f"{selector(unsupported)}: unsupported platform")

    bad = copy.deepcopy(manifest)
    platform = bad["spec"]["platforms"][0]
    platform["selector"]["matchExpressions"] = [
        {"key": "arch", "operator": "NotIn", "values": [selector(platform)[1]]}
    ]
    reject_manifest(bad, f"{selector(platform)}: selector must match only os and arch")

    bad = copy.deepcopy(manifest)
    platform = bad["spec"]["platforms"][0]
    platform["selector"]["matchLabels"]["distribution"] = "ubuntu"
    reject_manifest(bad, f"{selector(platform)}: selector must match only os and arch")

    for i, platform in enumerate(platforms):
        bad = copy.deepcopy(manifest)
        del bad["spec"]["platforms"][i]
        reject_manifest(bad, f"no platform entry for {selector(platform)}")

        bad = copy.deepcopy(manifest)
        changed = bad["spec"]["platforms"][i]
        # Change only this digest, even for the shared Darwin archive.
        changed["sha256"] = ("1" if platform["sha256"][0] == "0" else "0") + platform["sha256"][1:]
        reject_manifest(bad, mismatch(platform))

        bad = copy.deepcopy(manifest)
        changed = bad["spec"]["platforms"][i]
        executable = next(m for m in changed["files"] if m["from"] == changed["bin"])
        changed["files"].append(executable.copy())
        mappings = [(m["from"], m["to"]) for m in changed["files"]]
        prefix = f"{selector(platform)}: files should map {changed['bin']} and LICENSE to ., got "
        reject_manifest(bad, prefix + str(mappings))
        changed["files"].pop()
        executable["to"] = "elsewhere"
        mappings = [(m["from"], m["to"]) for m in changed["files"]]
        reject_manifest(bad, prefix + str(mappings))

    for uri in {platform["uri"] for platform in platforms}:
        name = uri.rsplit("/", 1)[-1]
        incomplete.write_text(
            "\n".join(line for line in lines if line.split()[1] != name) + "\n",
            encoding="utf-8",
        )
        rejects(rendered, incomplete, [mismatch(p) for p in platforms if p["uri"] == uri])

    # The OS and PyYAML supply the diagnostic details. Check the checker’s
    # own context and reject raw tracebacks without depending on their wording.
    def rejects_unreadable(path, checksums):
        result = check(path, checksums)
        prefix = f"{path}: cannot validate Krew manifest: "
        if result.returncode != 1 or not result.stderr.startswith(prefix) or "Traceback" in result.stderr:
            sys.exit(f"expected {prefix!r}, got exit {result.returncode}: {result.stderr}")

    rejects_unreadable(Path(work) / "missing.yaml", sums)
    rejects_unreadable(rendered, Path(work) / "missing-sums")
    for payload in (b"not YAML: [", b"{}", b"\xff"):
        altered.write_bytes(payload)
        rejects_unreadable(altered, sums)
    incomplete.write_text("bad-checksum-line\n", encoding="utf-8")
    rejects_unreadable(rendered, incomplete)

print("Krew manifests match; index identity and negative manifest checks passed")
