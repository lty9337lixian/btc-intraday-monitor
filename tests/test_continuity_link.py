"""Simulated post-interruption link diagnostics. No network, no remote process."""
import io
import random
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from monitor.phase5f import link,cold,wire,trial
from tests.test_continuity_watch import B,row,T


class Link(TestCase):
    def test_single_peer_and_limits(self):
        self.assertEqual(link.invocation(False).replace("timeout -s KILL 40 ","timeout 14400 "),cold.COMMAND)
        self.assertEqual(link.invocation(True).replace("-o IPQoS=none ",""),link.invocation(False))
        self.assertIn("/usr/bin/timeout -s KILL 40 ",link.invocation(True))
        data=link.source(B,T,link.SIZES[0])
        self.assertNotIn(b".backup(",data)
        self.assertNotIn(b"send_raw(sys.stdout.buffer,LIVE,set(skip),Guard())\n\nprobe()",data)
        self.assertNotIn(b"shutil.rmtree",data)
        self.assertIn(b"WATCH_BINDING=",data)
        self.assertIn(b"os.scandir(tmp)",data)
        self.assertIn(b"Guard(passive=True)",data)
        for binding,stamp,n in [("",T,link.SIZES[0]),(B,0,link.SIZES[0]),(B,T,32*wire.MIB)]:
            with self.assertRaises(ValueError):link.source(binding,stamp,n)

    def segment(self,n,*,count=0,bad=False,pending=(0,0)):
        s=io.BytesIO()
        wire.head(s,dict(scratch_since_start=count))
        wire.head(s,dict(size=n))
        data=random.Random(1 if bad else 20261226).randbytes(n)
        for i in range(0,n,131072):
            wire.head(s,dict(part=131072))
            s.write(data[i:i+131072])
        wire.head(s,dict(complete=wire.digest(data),rows=[
            dict(row(i),pending=p) for i,p in enumerate(pending)]))
        return io.BytesIO(s.getvalue())

    def test_sample_receipt_and_stop_conditions(self):
        n=link.SIZES[0]
        with patch.object(link.time,"monotonic",side_effect=[1.,3.]):
            out=link.measure(self.segment(n),n,B)
        self.assertFalse(out["transfer_authorised"])
        self.assertEqual(out['KiB_s'],128)
        for bad in [self.segment(n,count=1),self.segment(n,count=False),self.segment(n,bad=True),
                    io.BytesIO(self.segment(n).getvalue()[:-3])]:
            with self.assertRaises(ValueError):link.measure(bad,n,B)
        with self.assertRaises(ValueError):link.measure(self.segment(n),n,"a"*64)
        for pending in [(1,0),(0,1,0),(0,1)]:
            with self.assertRaisesRegex(ValueError,"unresolved"):
                link.measure(self.segment(n,pending=pending),n,B)

    def test_mid_payload_pending_stops_on_remote(self):
        class Guard:
            def poll(self):
                rows.append({"pending":len(rows)})
        rows=[]
        env=dict(Guard=Guard,WATCH_ROWS=rows,ensure=wire.ensure)
        exec(link.REMOTE.split("try:probe()")[0],env)
        g=env["ProbeGuard"]()
        g.poll()
        with self.assertRaisesRegex(ValueError,"unresolved"):g.poll()

    def test_preconditions_stop_before_connect(self):
        f=Path(self.enterContext(TemporaryDirectory())).resolve()
        store=cold.Store(f/"root")
        folder=cold.private(store.root/"trial")
        slot=trial.beijing_day(T)
        p=folder/f"{slot}-databases"
        cold.fresh(p,wire.encode(dict(baseline=B,action="db",at=T)))
        cold.fresh(Path(str(p)+".failed"),wire.encode(dict(at=T+70,baseline=B,reason="clock gap")))
        with patch.object(link.subprocess,"Popen") as mock,patch.object(cold,"BASE",store.root), \
             patch.object(cold,"timestamp",return_value=T+120):
            with self.assertRaisesRegex(ValueError,"wrong failure"):link.run(store)
            cold.fresh(Path(str(p)+".retry"),b"attempt")
            with self.assertRaisesRegex(ValueError,"not an interrupted"):link.run(store)
            mock.assert_not_called()
