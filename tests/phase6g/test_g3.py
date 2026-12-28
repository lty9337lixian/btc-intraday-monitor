"""Offline calendar boundaries, sealed sources, crash recovery and append-only checks."""
from datetime import date,timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch,AsyncMock
from io import BytesIO
from zipfile import ZipFile
import asyncio
import json
import unittest

from monitor.phase6g import g3 as g
from monitor.phase6g import calendar_quality as q
from monitor.phase6f import archives as a

M,DAY=q.M,q.DAY
DATE=date(2026,11,14)


def first():
    d,k,name=a.names("history")[0]
    path=a.origin("history")/(k+"-"+name)
    return d,k,name,path.read_bytes(),path.with_suffix(".zip.CHECKSUM").read_bytes()


class TestProgress(unittest.TestCase):
    def test_partial_and_mature(self):
        result=g.rehearsal()
        self.assertEqual(result,json.loads((g.DOC/"G3_rehearsal.json").read_bytes()))
        rows=result["trials"]
        self.assertEqual([r["utc"] for r in rows],[1,1,2,3,29,30])
        self.assertEqual([r["complete"] for r in rows],[0,0,0,1,27,28])
        self.assertFalse(any(r["scored"] for r in rows))
        self.assertEqual(rows[-2]["tail"],62)
        self.assertFalse(rows[-2]["all_inputs"])

    def test_actual_seed_has_no_observation_days(self):
        files=q.read_files("holdout")[:3]
        s,z=q.report("holdout",files)
        self.assertEqual(len(z),1)
        self.assertEqual(s["warmup"]["perp"]["verified"],480)
        self.assertEqual(s["warmup"]["spot"]["not_received"],960)
        self.assertEqual(s["days_available"],0)
        self.assertEqual(s["full"]["oi"]["verified"],0)
        self.assertEqual(s["full"]["oi"]["not_received"],8068)
        self.assertEqual(s["tail_end"],"2027-01-24 01:02")
        self.assertFalse(s["scored"])
        self.assertEqual(s["head"],json.loads((g.DOC/"G3_at_delivery.json").read_bytes())["head"])

    def test_utc_boundary(self):
        d=date(2026,12,25)
        t=(d-date(1970,1,1)).days*DAY+DAY
        present={(d,"perp"),(d,"oi")}
        slots={"perp":{t:True},"oi":{t-5*M:False}}
        self.assertEqual(q.coverage(slots,present,"perp",[t])["verified"],1)
        x=q.coverage(slots,present,"oi",[t-10*M,t-5*M,t])
        self.assertEqual((x["absent"],x["unavailable"],x["not_received"]),(1,1,1))

    def test_wrong_order(self):
        files=q.read_files("holdout")[:3]
        for blocked in (files[::-1],files[:2]+files[:1]):
            self.assertRaises(ValueError,q.sequence,"holdout",blocked)
        self.assertRaises(ValueError,q.sequence,"history",files)

    def test_old_archive_field_validation(self):
        d,k,n,raw,proof=first()
        self.assertEqual(len(q.inspect(raw,d,k,n)),1440)
        self.assertRaises(ValueError,q.inspect,raw,d+timedelta(days=1),k,n)
        self.assertRaises(ValueError,q.inspect,raw,d,k,"other.zip")
        b=BytesIO()
        with ZipFile(b,"w") as z:
            z.writestr("../bad.csv","bad\n")
        self.assertRaises(ValueError,q.inspect,b.getvalue(),d,k,n)

    def test_missing_anchor(self):
        with TemporaryDirectory() as tmp:
            folder=Path(tmp).resolve()/"checkpoint"
            ledger=[dict(utc="2026-12-25",n=1),dict(utc="2026-12-26",n=2)]
            self.assertEqual(g.compare(folder,ledger,write=True),2)
            head=g.sha256(g.encoded(ledger[1])).hexdigest()
            self.assertEqual(g.compare(folder,ledger,anchor=head),2)
            (folder/"2026-12-26.json").unlink()
            self.assertRaises(ValueError,g.compare,folder,ledger,write=True,anchor=head)
            self.assertFalse((folder/"2026-12-26.json").exists())

    def test_changed_or_reordered(self):
        with TemporaryDirectory() as tmp:
            folder=Path(tmp).resolve()/"checkpoint"
            ledger=[dict(utc="2026-12-25",n=1),dict(utc="2026-12-26",n=2)]
            g.compare(folder,ledger,write=True)
            self.assertRaises(ValueError,g.compare,folder,ledger[:1])
            f=folder/"2026-12-25.json"
            f.write_bytes(b"{}")
            self.assertRaises(ValueError,g.compare,folder,ledger,write=True)
            f.unlink()
            self.assertRaises(ValueError,g.compare,folder,ledger,write=True)

    def test_checkpoint_resume_no_overwrite(self):
        d,k,n,raw,proof=first()
        with TemporaryDirectory() as tmp:
            folder=Path(tmp).resolve()
            dest=folder/(k+"-"+n)
            c=dest.with_suffix(".zip.CHECKSUM")
            c.write_bytes(proof)
            g.add_pair(folder,d,k,n,raw,proof)
            self.assertEqual(dest.read_bytes(),raw)
            self.assertRaises(ValueError,g.add_pair,folder,d,k,n,raw,proof)
            self.assertEqual(c.read_bytes(),proof)

    def test_conflict_or_modified_archive_stops(self):
        d,k,n,raw,proof=first()
        with TemporaryDirectory() as tmp:
            folder=Path(tmp).resolve()
            dest=folder/(k+"-"+n)
            self.assertRaises(ValueError,g.add_pair,folder,d,k,n,raw+b"x",proof)
            self.assertFalse(list(folder.iterdir()))
            c=dest.with_suffix(".zip.CHECKSUM")
            c.write_bytes(b"conflict")
            self.assertRaises(ValueError,g.add_pair,folder,d,k,n,raw,proof)
            self.assertFalse(dest.exists())

    def test_not_mature_no_network(self):
        with patch.object(g,"retrieve",new_callable=AsyncMock) as transport:
            asyncio.run(g.advance([(date(2099,1,1),"perp","not-mature")]))
            transport.assert_not_called()

    def test_network_interruption_checkpoints_completed_days(self):
        sequence=[({"remaining":87},[("placeholder",)]),({"remaining":84},[])]
        with patch.object(g,"snapshot",side_effect=sequence) as ref, \
             patch.object(g,"advance",new=AsyncMock(side_effect=ConnectionError())):
            self.assertRaises(ConnectionError,g.intake,True)
            self.assertEqual(ref.call_count,2)

    def test_local_status_cannot_score(self):
        with patch.object(g,"advance",new_callable=AsyncMock) as network:
            s=g.intake()
            network.assert_not_called()
            self.assertFalse(s["scored"])
            self.assertEqual(len(s["days"]),28)
            self.assertEqual(s["archive_count"]+s["remaining"],90)
            if s["remaining"]:
                self.assertFalse(s["ready_for_offline_review"])
