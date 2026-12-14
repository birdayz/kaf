#!/usr/bin/env python3
"""Exercise the Krew publish decision with local copies of index responses."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


GATE = Path(__file__).with_name("krew_index.py").resolve()
PLUGIN = """kind: Plugin
metadata: {name: kaf}
spec:
  homepage: "https://github.com/birdayz/kaf" # quoted by the index
"""


class KrewIndex(unittest.TestCase):
    def gate(self, status, body, *, error=None):
        with tempfile.TemporaryDirectory() as tmp:
            index, output, summary = (Path(tmp) / s for s in ("index.yaml", "output", "summary"))
            if body is not None:
                index.write_bytes(body.encode("utf-8") if isinstance(body, str) else body)
            output.touch()
            summary.touch()
            run = subprocess.run(
                [sys.executable, GATE, str(status), index], capture_output=True, text=True,
                env=dict(os.environ, GITHUB_OUTPUT=str(output), GITHUB_STEP_SUMMARY=str(summary)),
            )
            self.assertEqual(run.returncode, int(error is not None), run.stderr)
            self.assertEqual(run.stderr, f"{error}\n" if error else "")
            if error:
                self.assertEqual(output.read_text(), "")
                self.assertEqual(summary.read_text(), "")
            return output.read_text(), summary.read_text(), run.stdout + run.stderr

    def test_update_only_our_plugin(self):
        for body in (PLUGIN, PLUGIN.replace('"', '')):
            output, summary, _ = self.gate(200, body)
            self.assertEqual(output, "indexed=true\n")
            self.assertEqual(summary, "")
        for body in (
            PLUGIN.replace("birdayz", "other"),
            PLUGIN.replace('kaf"', 'kaf/"'),
            PLUGIN.replace("name: kaf", "name: other"),
            PLUGIN.replace("Plugin", "List"),
        ):
            with self.subTest(body=body):
                self.gate(200, body, error="::error::The indexed kaf plugin does not point to this repository")
        for body in ("not YAML: [", "", "{}", "metadata: [kaf]", PLUGIN.replace("spec:", "wrong:")):
            with self.subTest(body=body):
                self.gate(200, body, error="::error::Invalid kaf plugin in the Krew index")

    def test_unreadable_index(self):
        for body in (None, b"\xff"):
            with self.subTest(body=body):
                self.gate(200, body, error="::error::Invalid kaf plugin in the Krew index")

    def test_first_submission(self):
        output, summary, log = self.gate(404, "Not Found")
        self.assertEqual(output, "")
        self.assertIn("plugins/kaf.yaml", summary)
        self.assertIn("::notice::", log)

    def test_other_status_is_not_a_missing_plugin(self):
        for status in (403, 429, 500, 503):
            self.gate(status, PLUGIN, error=f"::error::Cannot check Krew index (HTTP {status})")


if __name__ == "__main__":
    unittest.main()
