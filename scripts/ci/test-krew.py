"""Compare rendered manifests and exercise the release checker's failure paths."""

import copy
from pathlib import Path
import subprocess
import sys
import tempfile

import yaml


rendered, bot, tag, sums = sys.argv[1:]
checker = Path(__file__).with_name("check-krew.py")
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


def mismatch(platform):
    labels = platform["selector"]["matchLabels"]
    name = platform["uri"].rsplit("/", 1)[-1]
    key = labels["os"], labels["arch"]
    return f"{key}: checksum for {name} does not match SHA256SUMS"


with tempfile.TemporaryDirectory() as work:
    altered = Path(work) / "kaf.yaml"
    incomplete = Path(work) / "SHA256SUMS"
    for i, platform in enumerate(platforms):
        bad = copy.deepcopy(manifest)
        changed = bad["spec"]["platforms"][i]
        # Change only this digest, even for the shared Darwin archive.
        changed["sha256"] = ("1" if platform["sha256"][0] == "0" else "0") + platform["sha256"][1:]
        altered.write_text(yaml.safe_dump(bad), encoding="utf-8")
        rejects(altered, sums, [mismatch(platform)])

        bad = copy.deepcopy(manifest)
        changed = bad["spec"]["platforms"][i]
        next(mapping for mapping in changed["files"] if mapping["from"] == changed["bin"])["to"] = "elsewhere"
        altered.write_text(yaml.safe_dump(bad), encoding="utf-8")
        result = check(altered, sums)
        if result.returncode != 1 or "files should map" not in result.stderr:
            sys.exit(f"incorrect file destination accepted: exit {result.returncode}: {result.stderr}")

    for uri in {platform["uri"] for platform in platforms}:
        name = uri.rsplit("/", 1)[-1]
        incomplete.write_text(
            "\n".join(line for line in lines if line.split()[1] != name) + "\n",
            encoding="utf-8",
        )
        rejects(rendered, incomplete, [mismatch(p) for p in platforms if p["uri"] == uri])

print("Krew manifests match; all platform checksum and file-mapping controls passed")
