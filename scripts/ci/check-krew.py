#!/usr/bin/env python3
"""Validate a rendered Krew release manifest against its tag and SHA256SUMS."""

import argparse
from pathlib import Path
import re
import sys

import yaml

from krew_index import HOMEPAGE, is_kaf_plugin


def validate(doc, tag, hashes):
    errors = []
    if not is_kaf_plugin(doc):
        errors.append(f"expected Plugin/kaf with homepage {HOMEPAGE}")
    spec = doc["spec"]
    if spec.get("version") != tag:
        errors.append(f"expected plugin version {tag}")
    if len(spec["shortDescription"]) > 80:
        errors.append("shortDescription is longer than 80 characters")
    if not spec.get("description"):
        errors.append("spec.description is missing")

    want = {
        ("linux", "amd64"): f"kaf_{tag}_linux_amd64.tar.gz",
        ("linux", "arm64"): f"kaf_{tag}_linux_arm64.tar.gz",
        ("darwin", "amd64"): f"kaf_{tag}_darwin_universal.tar.gz",
        ("darwin", "arm64"): f"kaf_{tag}_darwin_universal.tar.gz",
        ("windows", "amd64"): f"kaf_{tag}_windows_amd64.zip",
    }
    seen = set()
    for platform in spec["platforms"]:
        labels = platform["selector"]["matchLabels"]
        key = labels["os"], labels["arch"]
        if set(platform["selector"]) != {"matchLabels"} or set(labels) != {"os", "arch"}:
            errors.append(f"{key}: selector must match only os and arch")
        if key in seen:
            errors.append(f"{key}: duplicate platform entry")
            continue
        seen.add(key)
        if key not in want:
            errors.append(f"{key}: unsupported platform")
            continue
        name = want[key]
        if platform.get("uri") != f"{HOMEPAGE}/releases/download/{tag}/{name}":
            errors.append(f"{key}: expected archive {name} under {tag}, got {platform.get('uri')}")
        digest = platform.get("sha256")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            errors.append(f"{key}: sha256 missing or invalid")
        if name not in hashes or digest != hashes[name]:
            errors.append(f"{key}: checksum for {name} does not match SHA256SUMS")
        exe = "kaf.exe" if key[0] == "windows" else "kaf"
        if platform.get("bin") != exe:
            errors.append(f"{key}: bin should be {exe}")
        files = [(f.get("from"), f.get("to")) for f in platform["files"]]
        if len(files) != 2 or set(files) != {(exe, "."), ("LICENSE", ".")}:
            errors.append(f"{key}: files should map {exe} and LICENSE to ., got {files}")
    for key in want:
        if key not in seen:
            errors.append(f"no platform entry for {key}")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--release", required=True, nargs=2, metavar=("TAG", "SHA256SUMS"))
    args = parser.parse_args()
    tag, sums = args.release
    try:
        hashes = {
            name: digest
            for digest, name in (line.split() for line in Path(sums).read_text(encoding="utf-8").splitlines())
        }
        errors = validate(yaml.safe_load(args.path.read_text(encoding="utf-8")), tag, hashes)
    except (OSError, UnicodeError, yaml.YAMLError, KeyError, TypeError, ValueError, AttributeError) as err:
        sys.exit(f"{args.path}: cannot validate Krew manifest: {err}")
    if errors:
        sys.exit("\n".join(errors))
    print(f"{args.path}: ok")


if __name__ == "__main__":
    main()
