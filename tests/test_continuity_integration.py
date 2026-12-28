"""In-memory production comparison and disposable, offline candidate test run."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from monitor.phase5f import integration as m

DRIVER="""
import sys,unittest
bound=[]
def offline(event,args):
    if event=="socket.bind" and args[1]==("127.0.0.1",0):
        bound.append(args[0])
        return
    if event=="socket.connect" and any(s.fileno()>=0 and s.getsockname()==args[1] for s in bound):
        return
    if event in ("socket.connect","socket.bind","socket.getaddrinfo","subprocess.Popen"):
        raise AssertionError("network or subprocess not allowed")
sys.addaudithook(offline)
sys.path.insert(0,".")
tests=["tests.test_"+k for k in ("maturity","experiment","monitor","tape","review",
                                 "reliability_2","reliability_4","reliability_5")]
suite=unittest.defaultTestLoader.loadTestsFromNames(tests)
result=unittest.TextTestRunner(buffer=True).run(suite)
sys.exit(0 if result.wasSuccessful() and not result.skipped else 1)
"""


class Integration(unittest.TestCase):
    def test_version_scope_and_locked_parts(self):
        base=m.build.candidate(5)
        before=m.model()
        self.assertEqual(sorted(k for k in base if base[k]!=before[k]),
                         ["monitor/capture.py","monitor/decision.py","monitor/quality.py"])
        self.assertEqual(set(before)-set(base),{"tests/test_maturity.py","tests/test_experiment.py",
                                               "monitor/experiment_commit.py"})
        self.assertEqual(m.manifest()["fingerprint"],m.manifest()["fingerprint"])
        with patch.dict(m.LOCKS,mature="0"*64),self.assertRaises(ValueError):m.model()

    def test_offline_candidate(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)
            for key,content in m.model().items():
                path=folder/key
                self.assertTrue(path.resolve().is_relative_to(folder.resolve()))
                path.parent.mkdir(parents=True,exist_ok=True)
                with path.open("xb") as f:f.write(content)
            p=subprocess.run([sys.executable,"-IB","-c",DRIVER],cwd=folder,
                env={"PATH":"/usr/bin:/bin","TMPDIR":tmp,"HOME":tmp,"TZ":"Asia/Shanghai"},
                capture_output=True,text=True,timeout=120)
            self.assertEqual(p.returncode,0,p.stderr[-3000:])
            self.assertIn("OK",p.stderr)
            print("Isolated model",p.stderr.split("Ran ")[-1].splitlines()[0])
