"""An in-progress capture or modified report must not lock a partial manifest."""
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from monitor.phase6h import h1,base
from .test_h1 import pair


class Publication(unittest.TestCase):
    def setUp(self):
        e=ExitStack()
        self.addCleanup(e.close)
        self.tmp=Path(e.enter_context(TemporaryDirectory())).resolve()
        for module in (base,h1):
            for attribute in ("DATA","DOC"):
                e.enter_context(patch.object(module,attribute,self.tmp))
        e.enter_context(patch.object(h1,"old_windows",return_value=(set(),{})))
        e.enter_context(patch.object(h1.precision,"historical",return_value=([],[],{})))
        self.session=e.enter_context(patch.object(h1.precision,"session",
                                                  return_value=([pair()],[dict(windows=1)])))
        self.inputs=e.enter_context(patch.object(h1,"inputs",return_value=b"clean"))

    def test_open_gzip_never_pins(self):
        self.session.side_effect=EOFError
        self.assertRaises(EOFError,h1.run,True)
        self.assertFalse(list(self.tmp.iterdir()))

    def test_ends_changed(self):
        self.inputs.side_effect=[b"first",b"changed"]
        self.assertRaises(ValueError,h1.run,True)
        self.assertFalse(list(self.tmp.iterdir()))

    def test_preserve_all_prior_outputs(self):
        f=self.tmp/"H1.json"
        f.write_bytes(b"original")
        self.assertRaises(ValueError,h1.run,True)
        self.assertEqual(list(self.tmp.iterdir()),[f])
        self.assertEqual(f.read_bytes(),b"original")

    def test_manifest_checked_before_replay_and_write_is_idempotent(self):
        a=h1.run(True)
        self.assertEqual(h1.run(False),a)
        self.assertEqual(h1.run(True),a)
        self.inputs.return_value=b"changed"
        self.session.reset_mock()
        self.assertRaises(ValueError,h1.run,True)
        self.session.assert_not_called()
        self.assertEqual((self.tmp/"H1_inputs.sha256").read_bytes(),b"clean")
