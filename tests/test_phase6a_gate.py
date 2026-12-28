import json
from pathlib import Path
import unittest
from unittest.mock import patch

from monitor.phase6a import gate


class RegisteredStudy(unittest.TestCase):
    def test_bad_freeze_prevents_replay(self):
        original = Path.read_bytes
        for name, data in (("freeze.sha256", b""), ("freeze.sha256", b"f" * 64),
                           ("pilot.json", b"{}")):
            with self.subTest(name=name, data=data), patch.object(
                    Path, "read_bytes", lambda path: data if path.name == name else original(path)
            ), patch.object(gate.pilot, "replay") as replay, self.assertRaises(ValueError):
                try:
                    gate.preflight()
                finally:
                    replay.assert_not_called()

    def test_changed_replay_rejected(self):
        expected = json.loads((gate.pilot.HERE / "pilot.json").read_bytes())
        for key in ("estimate", "freeze_sha256"):
            with patch.object(gate.pilot, "replay", return_value={**expected, key: None}), self.assertRaises(ValueError):
                gate.preflight()

    def test_postflight_digest_checked(self):
        freeze = gate.pilot.HERE / "freeze.sha256"
        expected = json.loads((gate.pilot.HERE / "pilot.json").read_bytes())
        saved = Path.read_bytes
        reads = iter((saved(freeze), b""))
        def changed(path):
            return next(reads) if path == freeze else saved(path)
        with patch.object(Path, "read_bytes", changed), patch.object(
                gate.pilot, "replay", return_value=expected), self.assertRaises(ValueError):
            gate.preflight()
