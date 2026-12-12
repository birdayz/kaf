#!/usr/bin/env python3
"""Checks the Krew manifest template (packaging/krew/kaf.yaml) for what krew-index requires
and what release.yml builds: the template placeholders are replaced the way the
krew-release-bot does, then the YAML is parsed. Standard library plus PyYAML (preinstalled
on GitHub's runners; `uv run --with pyyaml` elsewhere)."""
import re
import sys

import yaml

path = sys.argv[1]
text = open(path, encoding="utf-8").read()
tag = "v9.9.9"
text = text.replace("{{ .TagName }}", tag)
# {{addURIAndSha "URL" .TagName }} -> uri/sha256 lines
text = re.sub(
    r'\{\{addURIAndSha "([^"]+)" [^}]*\}\}',
    lambda m: f"uri: {m.group(1)}\n      sha256: \"{'0' * 64}\"",
    text,
)
doc = yaml.safe_load(text)
spec = doc["spec"]

errors = []
if doc["kind"] != "Plugin" or doc["metadata"]["name"] != "kaf":
    errors.append("kind/name must be Plugin/kaf")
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
    if len(p["sha256"]) != 64:
        errors.append(f"{sel}: sha256 missing")
    exe = "kaf.exe" if sel["os"] == "windows" else "kaf"
    if p["bin"] != exe:
        errors.append(f"{sel}: bin should be {exe}")
    files = {f["from"] for f in p["files"]}
    if files != {exe, "LICENSE"}:
        errors.append(f"{sel}: files should be {exe} and LICENSE, got {files}")
for key, name in want.items():
    p = seen.get(key)
    if p is None:
        errors.append(f"no platform entry for {key}")
    elif not p["uri"].endswith("/" + name):
        errors.append(f"{key}: uri should end with {name}, is {p['uri']} (xtask archive names)")

if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print(f"{path}: ok ({len(seen)} platforms)")
