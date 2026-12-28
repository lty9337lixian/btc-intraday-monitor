"""Storage split, traversal rejection and exact evidence integrity."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from monitor.phase6h import base as b, h1, reaction, view


class Layout(unittest.TestCase):
    def test_separate_local_directory(self):
        self.assertEqual(b.DATA.parent,b.ROOT.parent)
        self.assertFalse(b.DATA.is_relative_to(b.ROOT))
        self.assertFalse((b.ROOT/"runtime/phase6h_20261226").exists())
        self.assertEqual(h1.inputs(),(b.DOC/"H1_inputs.sha256").read_bytes())
        self.assertTrue(all(p.split("  ")[1].startswith("../"+b.DATA_NAME+"/")
                            for p in h1.inputs().decode().splitlines()))
        reaction.guards()

    def test_exact_names_only(self):
        for n in ("../"+b.DATA_NAME+"/../x","../"+b.DATA_NAME+"-2/f","../unknown/f",
                  "monitor/phase6h/../../outside","tests/phase6h/./file",
                  "docs/runbooks/phase6h_20261226//file","runtime/x","/tmp/abs"):
            self.assertRaises(ValueError,b.evidence_file,n)

    def test_no_linked_data_or_nested_repository(self):
        with TemporaryDirectory() as tmp:
            parent=Path(tmp).resolve()
            root=parent/"btc-intraday-monitor"
            root.mkdir()
            target=parent/b.DATA_NAME
            self.assertEqual(b.data_location(root),target)
            target.symlink_to(root)
            self.assertRaises(ValueError,b.data_location,root)
            target.unlink()
            target.mkdir()
            (target/".git").write_text("test")
            self.assertRaises(ValueError,b.data_location,root)
            (target/".git").unlink()
            (target/"linked").symlink_to(root)
            with patch.object(b,"DATA",target):
                self.assertRaises(ValueError,b.evidence_file,"../"+b.DATA_NAME+"/linked/file")
            (parent/".git").mkdir()
            self.assertRaises(ValueError,b.data_location,root)

    def test_dashboard_and_relative_links(self):
        built=view.render(view.main_data())
        self.assertEqual(built,(b.DATA/"reaction.html").read_bytes())
        link="../btc-intraday-monitor/docs/runbooks/phase6h_20261226/H2.md"
        self.assertIn(link.encode(),built)
        self.assertEqual((b.DATA/link).resolve(),b.DOC/"H2.md")
