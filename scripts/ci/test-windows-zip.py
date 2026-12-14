#!/usr/bin/env python3
"""Run the user guide's Windows ZIP instructions under Restricted, without a .ps1."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import zipfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shell", choices=("powershell", "pwsh"))
    args = parser.parse_args()
    guide = Path("docs/user-guide.md").read_text(encoding="utf-8")
    block, = re.findall(r"^```powershell\n(.+?)\n```$", guide, re.M | re.S)
    name, = re.findall(r"kaf_v[0-9.]+_windows_amd64\.zip", block)
    cmd = [args.shell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Restricted", "-Command", block]
    # Like test-install-ps1.sh, use an inbox executable with an offline --version.
    exe = Path(os.environ["SystemRoot"]) / "System32" / "curl.exe"
    with tempfile.TemporaryDirectory(prefix="kaf zip ") as tmp:
        work = Path(tmp)
        with zipfile.ZipFile(work / name, "w") as archive:
            archive.write(exe, "kaf.exe")
        sums = work / "SHA256SUMS"
        dest = work / "kaf"
        sums.write_text(f"{'0' * 64}  {name}\n", encoding="ascii")
        bad = subprocess.run(cmd, cwd=work, capture_output=True, timeout=30)
        if bad.returncode == 0 or b"Checksum mismatch" not in bad.stderr or dest.exists():
            raise AssertionError(f"expected rejection before extraction: {bad}")
        digest = hashlib.sha256((work / name).read_bytes()).hexdigest()
        sums.write_text(f"{digest}  {name}\n", encoding="ascii")
        dest.mkdir()
        sentinel = dest / "keep.txt"
        sentinel.write_bytes(b"unrelated")
        collision = subprocess.run(cmd, cwd=work, capture_output=True, timeout=30)
        if (collision.returncode == 0 or b"Choose a directory without a kaf folder" not in collision.stderr
                or list(dest.iterdir()) != [sentinel] or sentinel.read_bytes() != b"unrelated"):
            raise AssertionError(f"expected to leave an existing directory alone: {collision}")
        sentinel.unlink()
        dest.rmdir()
        output = subprocess.check_output(cmd, cwd=work, timeout=30)
        if b"curl " not in output or (dest / "kaf.exe").read_bytes() != exe.read_bytes():
            raise AssertionError(f"expected the fixture executable, got {output!r}")


if __name__ == "__main__":
    main()
