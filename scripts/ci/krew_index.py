#!/usr/bin/env python3
"""Only let the release bot update kaf's own existing Krew entry."""

import os
from pathlib import Path
import sys

import yaml


HOMEPAGE = "https://github.com/birdayz/kaf"


def is_kaf_plugin(entry):
    """Check the identity shared by release and index manifests."""
    kind = entry["kind"]
    name = entry["metadata"]["name"]
    homepage = entry["spec"]["homepage"]
    return (kind, name, homepage) == ("Plugin", "kaf", HOMEPAGE)


def main(status, path):
    if status == "404":
        print("::notice::Krew needs an initial submission by the plugin author. No update PR was opened.")
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            print("Submit the release asset `kaf.yaml` to krew-index as `plugins/kaf.yaml`. See docs/krew.md.", file=summary)
        return
    if status != "200":
        sys.exit(f"::error::Cannot check Krew index (HTTP {status})")

    try:
        entry = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        matches = is_kaf_plugin(entry)
    except (OSError, UnicodeError, yaml.YAMLError, KeyError, TypeError):
        sys.exit("::error::Invalid kaf plugin in the Krew index")
    if not matches:
        sys.exit("::error::The indexed kaf plugin does not point to this repository")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print("indexed=true", file=output)


if __name__ == "__main__":
    main(*sys.argv[1:])
