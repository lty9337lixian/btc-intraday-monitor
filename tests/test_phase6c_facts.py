"""6C-1 离线测试，所有写入都在私有临时子目录。"""
from contextlib import closing
import hashlib
import os
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless

from monitor import review_store, storage
from monitor.minute_review import GRACE, MIN_HISTORY, VERSION, build, facts, missing
from monitor.phase6c import HOME, publish
from monitor.phase6c.facts import Archive
from monitor.phase6c.store import DAY, M, ROOT, START, cache, edition, midnight
from monitor.supply_source import DECISION_VERSION

DAY1 = "2026-12-14"
END = midnight(START)+DAY
ASOF = END+65*M
FIELD = ROOT / "runtime/phase5b/field01"


def raw(t, price="100"):
    return [t-M, price, "200", "80", price, "2", t-1, "200", 2, "1.4", "140", "0"]


def insert(conn, t, *, delay=20, event=False, unknown=False, price="100"):
    markets = {}
    for m in ("perp", "spot"):
        bar = dict(seq=1, received=t+1, ready=t+5, raw=raw(t,price))
        markets[m] = missing("startup") if unknown else facts(m,t,bar,None)
    history = [(t-(i+1)*M,"1") for i in range(MIN_HISTORY)] if event else []
    card = build(t, markets, history)
    card.update(generated=t+GRACE+1, run="fixture")
    fence = dict(at=t+GRACE, reason="startup" if unknown else None)
    conn.execute("INSERT INTO cards VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                 (VERSION,t,"fixture",card["generated"],t+GRACE+delay,card["result"],
                  None,None,card["compare"],storage.encode(card),storage.encode(fence)))


class Fixture(TestCase):
    def setUp(self):
        HOME.mkdir(mode=0o700, exist_ok=True)
        temp = TemporaryDirectory(dir=HOME)
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.source = self.path/"cold"
        self.source.mkdir(mode=0o700)
        self.out = self.path/"viewer"
        self.viewer = Archive(self.out)
        with self.review() as v, v:
            v.executescript(review_store.DDL)
            insert(v, START+M, unknown=True)
            insert(v, END-61*M, event=True)
            insert(v, END-59*M)
            insert(v, END, event=True)
            insert(v, END+M, price="110")
            insert(v, END+2*M)
            insert(v, END+62*M, price="95")
        with self.record() as db, db:
            db.executescript(storage.DDL)

    def review(self):
        return closing(sqlite3.connect(self.source/"review.sqlite"))

    def record(self):
        return closing(sqlite3.connect(self.source/"record.sqlite"))

    def update(self, stamp=ASOF):
        return publish(self.source, stamp, directory=self.out)


class Facts(Fixture):
    def test_closed_days_and_loss(self):
        with self.assertRaises(ValueError):
            self.update(END+GRACE-1)
        first = self.update(END+GRACE)
        self.assertEqual((first["days"],first["cards"],first["slots"]), (1,3,609))
        p = self.viewer.review()
        self.assertEqual(p["day"],DAY1)
        self.assertEqual(len(p["chart"]),609)
        self.assertEqual(p["shown"],3)
        self.assertEqual(p["chart"][-1][1:], [None]*3)
        self.assertEqual(p["statuses"]["unknown"],1)
        self.assertNotIn("audit",p)
        self.assertNotIn("labels",p["events"][0])
        second = self.update()
        self.assertEqual((second["added"],second["changed"],second["cards"]), (0,[DAY1],4))
        self.assertEqual(self.update()["changed"],[])
        with self.assertRaises(ValueError):
            self.viewer.review("2026-12-15")
        other = self.update(ASOF+3*DAY)
        self.assertEqual((other["added"],other["latest"],other["cards"]), (3,"2026-12-17",7))
        self.assertEqual(other["missing"], 609+3*1440-7)
        lost = self.viewer.review("2026-12-16")
        self.assertEqual(lost["due"],1440)
        self.assertEqual(lost["shown"],0)
        self.assertIsNone(lost["markets"]["perp"]["net"])
        self.assertIsNone(lost["funding_rate"])
        with cache(self.out) as c:
            self.assertEqual(c.execute("SELECT count(*) FROM generations").fetchone()[0],3)
            self.assertEqual(c.execute("SELECT count(*) FROM editions").fetchone()[0],5)

    def test_publish_boundary_and_cross_midnight(self):
        self.update()
        def score(at, idx=-1):
            return self.viewer.review(DAY1,at,reveal=True)["events"][idx]["labels"][-1]
        self.assertEqual(len(self.viewer.review(at=END+GRACE+19)["events"]),1)
        self.assertEqual(len(self.viewer.review(at=END+GRACE+20)["events"]),2)
        for end, index in ((END+M,0),(END+62*M,-1)):
            due = end+GRACE
            self.assertEqual(score(due-1,index)["state"],"pending")
            waiting = score(due+19,index)
            self.assertEqual(waiting["state"],"awaiting")
            self.assertFalse(set(waiting)&{"exit","published","entry","bp"})
            ready = score(due+20,index)
            self.assertEqual(ready["state"],"scorable")
            self.assertEqual(ready["published"],due+20)
        self.assertEqual(score(ASOF)["exit"],"95")
        self.update(ASOF+DAY)
        self.assertEqual(score(ASOF)["exit"],"95")
        for params in (dict(at=ASOF,final=True),dict(at=True),dict(final=1),dict(reveal="yes"),
                       dict(at=ASOF+2*DAY),dict(at=START-1)):
            with self.assertRaises(ValueError):
                self.viewer.review(DAY1,**params)

    def test_decision_ready_and_live_only(self):
        t = END-M
        with self.record() as db, db:
            decision = storage.encode(dict(cutoff=END+10000, written=END+10999, reason="slow"))
            db.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)",
                       (DECISION_VERSION,END,"gap",0,0,decision))
            db.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)",
                       (DECISION_VERSION,END-5*M,"gap",0,0,'{"reason":"offline"}'))
            for kind, src, event, ready, value in (
                ("oi_live","rest_live",t,t+200,"4500"),
                ("oi_live","rest_live",t,t+300,"4600"),
                ("oi_live","rest_live",t+100,None,"4900"),
                ("oi_live","rest_history",t+400,t+500,"4700"),
                ("oi_5m","rest_history",t+600,t+700,"4800"),
                ("funding_live","ws",t,t+900,"0.00001"),
                ("funding_settled","rest_history",t+1000,t+1100,"0.009"),
                ("funding_live","ws",t+2000,t+3000,"nan")):
                db.execute("INSERT INTO market(kind,t,value,detail,source,received,ready) "
                           "VALUES(?,?,?,?,?,?,?)",(kind,event,value,"{}",src,event+1,ready))
        self.update()
        read = lambda at: self.viewer.review(at=at)
        self.assertIsNone(read(t+199)["oi"])
        self.assertEqual(read(t+200)["oi"],"4500")
        self.assertEqual(read(t+300)["oi"],"4600")
        self.assertEqual(read(ASOF)["oi"],"4600")
        self.assertIsNone(read(t+899)["funding_rate"])
        self.assertEqual(read(t+900)["funding_rate"],"0.00001")
        self.assertIsNone(read(t+3000)["funding_rate"])
        self.assertEqual(read(END+10998)["decisions"],[])
        self.assertEqual(read(END+10999)["decisions"][0]["result"],"gap")

    def test_revisions_only_afterward(self):
        with self.review() as v, v:
            for seq, ready, p in ((1, END+123, "120"),(2, ASOF+1,"135")):
                payload = storage.encode({"rows":[raw(END-i*M,p) for i in (3,2,1,0)]})
                v.execute("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?)",
                          ("fixture","perp_bar",seq,END,END,ready,None,payload))
        self.update()
        first, later = self.viewer.review(), self.viewer.review(final=True)
        self.assertEqual(first["markets"]["perp"]["close"],"100")
        self.assertEqual(later["markets"]["perp"]["close"],"120")
        self.assertEqual(later["audit"]["revised_closes"],1)
        self.assertIsNone(later["markets"]["spot"]["close"])
        self.assertEqual(first["events"],later["events"])
        self.update(ASOF+2)
        self.assertEqual(self.viewer.review(final=True)["markets"]["perp"]["close"],"135")
        self.assertEqual(self.viewer.review()["markets"]["perp"]["close"],"100")

    def test_refuse_regression_and_atomic_failure(self):
        first = self.update()
        with self.review() as v, v:
            v.execute("DELETE FROM cards WHERE end=?",(END,))
        for stamp in (ASOF,ASOF+DAY,ASOF-1,True,10**15):
            with self.assertRaises(ValueError):
                self.update(stamp)
        self.assertEqual(self.viewer.status(),first)
        with self.review() as v, v:
            insert(v, END, event=True)
            insert(v, END+90*M)
            v.execute("UPDATE cards SET body='{}' WHERE end=?",(END+90*M,))
        with self.assertRaises((ValueError,KeyError)):
            self.update(ASOF+DAY)
        self.assertEqual(self.viewer.status(),first)
        with cache(self.out) as c:
            self.assertEqual(c.execute("SELECT count(*) FROM originals").fetchone()[0],7)

    def test_late_commit_and_out_of_order_observation(self):
        self.update()
        self.assertIsNone(self.viewer.review()["oi"])
        t = END-M
        with self.record() as db, db:
            for ready,value in ((t+200,"200"),(t+100,"100")):
                db.execute("INSERT INTO market(kind,t,value,detail,source,received,ready) "
                           "VALUES('oi_live',?,?,'{}','rest_live',?,?)",(t,value,t+1,ready))
            db.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)",
                       (DECISION_VERSION,END,"gap",0,0,storage.encode(
                        dict(cutoff=END+10000,written=ASOF+2,reason="delayed"))))
        self.assertEqual(self.update(ASOF+1)["changed"],[DAY1])
        self.assertEqual(self.viewer.review(at=t+100)["oi"],"100")
        self.assertEqual(self.viewer.review()["oi"],"200")
        self.assertEqual(self.viewer.review(at=ASOF+1)["decisions"],[])
        self.update(ASOF+2)
        self.assertEqual(len(self.viewer.review(at=ASOF+2)["decisions"]),1)

    def test_lost_revision_and_latest_invalid(self):
        def add(v,i,price):
            data = storage.encode({"rows":[raw(END-j*M, price) for j in (3,2,1,0)]})
            v.execute("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?)",
                      ("fixture","perp_bar",i,END,END,END+100*i,None,data))
        with self.review() as v, v:
            add(v,1,"120")
            add(v,2,"130")
        self.update()
        with self.review() as v, v:
            v.execute("DELETE FROM evidence WHERE seq=2")
        with self.assertRaises(ValueError):
            self.update(ASOF+1)
        self.assertEqual(self.viewer.review(final=True)["markets"]["perp"]["close"],"130")
        with self.review() as v, v:
            add(v,2,"130")
            add(v,3,"300")
        self.update(ASOF+2)
        later=self.viewer.review(final=True)
        self.assertIsNone(later["markets"]["perp"]["close"])
        self.assertEqual(later["audit"]["invalid_revisions"],4)
        self.assertEqual(later["audit"]["last_revision"],END+300)

    def test_lost_physical_second_refused(self):
        t=START
        value=dict(bid10=1,ask10=1,i10=0,coverage=[11,11],generation="test",u=1,
                   sampled=t+40,received=t,exchange=t)
        with self.record() as db, db:
            db.execute("INSERT INTO seconds VALUES(?,?,?)",(t,1,storage.encode(value)))
        self.update()
        self.assertEqual(self.viewer.review(final=True)["audit"]["physical_seconds"],1)
        with self.record() as db, db:
            db.execute("DELETE FROM seconds")
        with self.assertRaises(ValueError):
            self.update(ASOF+1)
        self.assertEqual(self.viewer.review(final=True)["audit"]["physical_seconds"],1)

    def test_same_length_second_body_loss_or_ok_swap(self):
        with self.record() as db, db:
            for t,ok in ((START,1),(START+1000,0)):
                value=dict(bid10=1,ask10=1,i10=0,coverage=[11,11],generation="test",u=1,
                           sampled=t+40,received=t,exchange=t)
                db.execute("INSERT INTO seconds VALUES(?,?,?)",(t,ok,storage.encode(value)))
        self.update()
        with self.record() as db, db:
            db.execute("UPDATE seconds SET ok=1-ok")
        with self.assertRaises(ValueError):
            self.update(ASOF+1)
        with self.record() as db, db:
            db.execute("UPDATE seconds SET ok=1-ok")
            db.execute("UPDATE seconds SET body='{}' WHERE t=?",(START,))
        with self.assertRaises(ValueError):
            self.update(ASOF+2)
        self.assertEqual(self.viewer.status()["asof"],ASOF)

    def test_strict_paths_and_tampered_cache(self):
        self.update()
        link = self.path/"link"
        link.symlink_to(self.source)
        for path in (link,Path("runtime/live"), ROOT/"runtime/live"):
            with self.assertRaises((ValueError, FileNotFoundError)):
                publish(path, ASOF+1, directory=self.out)
        for name in ("review.publish","capture.lock","review.sqlite-wal","record.sqlite-shm"):
            f=self.source/name
            f.touch()
            with self.assertRaises(ValueError):
                self.update(ASOF+1)
            f.unlink()
        self.assertEqual((self.out/"daily.sqlite3").stat().st_mode&0o077,0)
        with cache(self.out,write=True) as conn:
            conn.execute("UPDATE editions SET seal='wrong'")
        with self.assertRaises(ValueError):
            self.viewer.review()

    @skipUnless((FIELD/"record.sqlite").exists(),"仅本机历史副本")
    def test_actual_field_copy(self):
        def hashes():
            return [hashlib.sha256((self.source/name).read_bytes()).hexdigest()
                    for name in ("record.sqlite","review.sqlite")]
        for name in ("record.sqlite","review.sqlite"):
            self.assertEqual((FIELD/(name+"-wal")).stat().st_size,0)
            shutil.copyfile(FIELD/name,self.source/name)
        before = hashes()
        result = self.update()
        self.assertEqual(before,hashes())
        self.assertEqual(result["cards"],3)
        self.assertEqual(self.viewer.review()["markets"]["perp"]["minutes"],2)
        self.assertEqual(set(os.listdir(self.source)),{"record.sqlite","review.sqlite"})
        with cache(self.out) as conn:
            data = edition(conn,DAY1)
        self.assertEqual(len(data["observed"]["oi_live"]),3)
        self.assertEqual(len(data["points"]),1)
