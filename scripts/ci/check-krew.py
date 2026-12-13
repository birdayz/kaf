#!/usr/bin/env python3
"""Checks the Krew manifest template (packaging/krew/kaf.yaml) for what krew-index requires
and what release.yml builds: the template placeholders are replaced the way the
krew-release-bot does, then the YAML is parsed. Standard library plus PyYAML (preinstalled
on GitHub's runners; `uv run --with pyyaml` elsewhere). Pass a tag and SHA256SUMS
to check an already rendered release manifest against its actual archives."""
import argparse
import re
import sys

import yaml

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("path")
parser.add_argument("--release", nargs=2, metavar=("TAG", "SHA256SUMS"))
args = parser.parse_args()
path = args.path
text = open(path, encoding="utf-8").read()
if args.release:
    tag, sums = args.release
    with open(sums, encoding="utf-8") as checksums:
        hashes = {name: digest for digest, name in (line.split() for line in checksums)}
else:
    tag = "v9.9.9"
    text = text.replace("{{ .TagName }}", tag)
    # The bot indents sha256 by four spaces unless we request six.
    text = re.sub(
        r'\{\{addURIAndSha "([^"]+)" \.TagName \| indent 6 \}\}',
        lambda m: f"uri: {m.group(1)}\n      sha256: \"{'0' * 64}\"",
        text,
    )
doc = yaml.safe_load(text)
spec = doc["spec"]

errors = []
if doc["kind"] != "Plugin" or doc["metadata"]["name"] != "kaf":
    errors.append("kind/name must be Plugin/kaf")
if spec["version"] != tag:
    errors.append(f"expected plugin version {tag}")
if len(spec["shortDescription"]) > 80:
    errors.append("shortDescription is longer than 80 characters")
for key in ("homepage", "description", "version"):
    if not spec.get(key):
        errors.append(f"spec.{key} is missing")

want = {
    ("linux", "amd64"): f"kaf_{tag}_linux_amd64.tar.gz",
    ("linux", "arm64"): f"kaf_{tag}_linux_arm64.tar.gz",
    ("darwin", "amd64"): f"kaf_{tag}_darwin_universal.tar.gz",
    ("darwin", "arm64"): f"kaf_{tag}_darwin_universal.tar.gz",
    ("windows", "amd64"): f"kaf_{tag}_windows_amd64.zip",
}
seen = {}
for p in spec["platforms"]:
    sel = p["selector"]["matchLabels"]
    seen[(sel["os"], sel["arch"])] = p
    if not p["uri"].startswith("https://github.com/birdayz/kaf/releases/download/"):
        errors.append(f"{sel}: uri is not a release asset: {p['uri']}")
    if not re.fullmatch(r"[0-9a-f]{64}", str(p.get("sha256", ""))):
        errors.append(f"{sel}: sha256 missing or invalid")
    exe = "kaf.exe" if sel["os"] == "windows" else "kaf"
    if p["bin"] != exe:
        errors.append(f"{sel}: bin should be {exe}")
    files = [(f.get("from"), f.get("to")) for f in p["files"]]
    if len(files) != 2 or set(files) != {(exe, "."), ("LICENSE", ".")}:
        errors.append(f"{sel}: files should map {exe} and LICENSE to ., got {files}")
if len(spec["platforms"]) != len(want):
    errors.append("expected one entry for each supported platform")
for key, name in want.items():
    p = seen.get(key)
    if p is None:
        errors.append(f"no platform entry for {key}")
    elif p["uri"] != f"https://github.com/birdayz/kaf/releases/download/{tag}/{name}":
        errors.append(f"{key}: expected archive {name} under {tag}, got {p['uri']}")
    elif args.release and (name not in hashes or p.get("sha256") != hashes[name]):
        errors.append(f"{key}: checksum for {name} does not match SHA256SUMS")

if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print(f"{path}: ok ({len(seen)} platforms)")
