"""No remote, no socket, synthetic sample only."""
import io
import random
from unittest import TestCase
from unittest.mock import patch
from monitor.phase5f import path_sample as s, path_check as c,wire,link,cold
from tests.test_continuity_watch import T,B,row

SSH="192.0.2.3 56128 198.51.100.27 22"


class LinkPath(TestCase):
    def test_exact_tuple_or_stop(self):
        self.assertEqual(s.peer_args(SSH),["-Hnti","-4","state","established","src","198.51.100.27",
            "and","sport","=",":22","and","dst","192.0.2.3","and","dport","=",":56128"])
        for x in ("",SSH+" extra",SSH+";whoami",SSH.rsplit(" ",1)[0]+" 0",
                  "::1 4000 127.0.0.1 22","fe80::1%1 4000 ::1 22"):
            with self.assertRaises(ValueError):s.peer_args(x)
        with patch.object(s.os.path,"isfile",return_value=True),patch.object(s.subprocess,"check_output") as m:
            self.assertEqual(s.own_tcp("bad"),dict(unavailable=True))
            m.assert_not_called()

    def test_redacted_tcp(self):
        body=("0 8192 198.51.100.27:22 192.0.2.3:56128\n\t cubic rtt:221.4/7.3 cwnd:2 "
              "mss:1448 bytes_sent:200000 bytes_retrans:91000 retrans:1/35 minrtt:201.1\n")
        for v in (body,"ESTAB "+body):
            d=s.tcp_fields(v)
            self.assertEqual(d,dict(sendq=8192,rtt_ms=221.4,min_rtt_ms=201.1,cwnd=2,
                                    mss=1448,bytes_sent=200000,bytes_retrans=91000,retrans_total=35))
        with self.assertRaises(ValueError):s.tcp_fields(body+body)
        log=",state,bytes_in,rx_ooo,rtt_avg,foo\naddr,Established,85321,5257,190.2 ms,hidden\n"
        self.assertEqual(c.mac_fields(log),dict(bytes_in=85321,rx_ooo=5257,rtt_avg_ms=190.2))
        self.assertIsNone(c.mac_fields(log+log))

    def test_remote_program_restricted(self):
        self.assertEqual(c.command().replace(' "$SSH_CONNECTION"',''),link.invocation(False))
        for mode in c.MODES:
            src=c.script(mode,B)
            self.assertIn(b"    protect()\n    sample(",src)
            self.assertNotIn(b".backup(",src)
            self.assertNotIn(b"shutil.rmtree",src)
        with self.assertRaises(ValueError):c.script("new",B)
        with patch.object(c,"PIN","e"*64),self.assertRaises(ValueError):c.script("burst",B)

    def message(self,mode="burst",*,pending=0,bad=False,**changes):
        f=io.BytesIO()
        n=c.SIZE if mode!="inspect" else 0
        data=random.Random(7123).randbytes(n)
        wire.head(f,dict(plan=mode,n=n))
        wire.head(f,dict(begin=wire.digest(data)))
        f.write(data[::-1] if bad else data)
        rows=[dict(row(i),pending=p,pid=1,restarts=0,started=T-1,archive="ok")
              for i,p in enumerate((0,pending,0))]
        disk=dict(total=2**36,fs="ext2/ext3",readonly=True,same_scratch_device=True,
                  inodes=100,available_inodes=50,main=rows[0]["sizes"])
        body=dict(end=wire.digest(data),tcp=[dict(unavailable=True)],disk=disk,
                  rows=rows,generated_ms=0,pipe_ms=0)
        wire.head(f,dict(body,**changes))
        f.seek(0)
        return f

    def test_receiver_verified(self):
        with patch.object(cold,"timestamp",return_value=row(2)["ms"]):
            for mode in c.MODES:
                x=c.validated(self.message(mode),mode,B,lambda:None)
                self.assertEqual(x['size'],c.SIZE if mode!="inspect" else 0)
            for f in (self.message(bad=True),self.message(pending=1),self.message("small"),
                      self.message(pipe_ms="private"),self.message(disk=dict(private=1)),
                      io.BytesIO(self.message().getvalue()[:-8])):
                with self.assertRaises(ValueError):c.validated(f,"burst",B,lambda:None)

    def test_pre_guard_pending_bails(self):
        with patch.object(s,"WATCH_ROWS",[dict(pending=1)]),patch.object(s.Guard,"poll"):
            obj=object.__new__(s.SafeSample)
            with self.assertRaisesRegex(ValueError,"unresolved"):obj.poll()
