"""Fixtures never contact a remote service or open a live store."""
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monitor.phase6f import pilot as p
from monitor.phase6e.forward import Stream
from monitor.phase6f.base import strict_json

T = 1798128000000
ORIGIN = [T,200_000]


def at(n):
    return [T+n,200_000+n]


def sample(t):
    n = t-T
    def pair(ms, body=None):
        d = n+ms
        return {m:dict(begin=at(d),end=at(d+100),body=deepcopy(body) if body is not None
                       else dict(serverTime=t+ms+50)) for m in p.MARKETS}
    bars = [[t-p.M,"100","102","98","101","10",t-1,"1000",23,"6","600","0"]]
    return dict(before=pair(18000),bars=pair(18500,bars),ready=at(n+18700),
                after=pair(19000),done=at(n+19500))


def decision(stream,x):
    t = stream.t
    card = p.make_card(t,ORIGIN,x["before"],x["bars"],x["ready"])
    f = stream.plan(card,t+18800)
    proof = dict(t=t,source="observed",at=t+18900,decision=p.digest(f))
    stream.accept(f,proof)
    return f,proof


def fixture(base):
    with patch.object(p.record,"millis",return_value=T):
        d = p.record.create(base)
    cfg = p.plan(d,ORIGIN)
    p.publish(base/"schedule",p.encoded(cfg))
    c = p.record.read(d/"calendar")
    stream = Stream(c["first"],c["start"],c["stop"],"observed",p.digest(c))
    for _ in range(3):
        t = stream.t
        x = sample(t)
        frame, proof = decision(stream,x)
        for name, obj in [(base,x),(d/"decisions",frame),(d/"receipts",proof)]:
            p.publish(name/str(t),p.encoded(obj))
    return d


class Pilot(unittest.TestCase):
    def setUp(self):
        self.x = sample(T)
        self.frame,self.proof = decision(Stream(T,T+86400000,T+172800000,
                                               "observed","0"*64), self.x)

    def validate(self):
        return p.validate(T,ORIGIN,self.x,self.frame,self.proof)

    def test_valid(self):
        self.assertEqual(self.frame["card"]["spot"],[23,"100","101","1000","600","200","aggregate"])
        self.assertEqual(self.validate()["spare_ms"],40350)

    def test_bad_clock(self):
        for v in (T,True,T+40000):
            self.x["after"]["perp"]["body"]["serverTime"] = v
            self.assertRaises(ValueError,self.validate)

    def test_clock_jump_and_reverse(self):
        for d in (-300,101,60000):
            self.x = sample(T)
            self.x["bars"]["spot"]["begin"][1] += d
            self.assertRaises(ValueError,self.validate)

    def test_slow_or_out_of_sequence(self):
        self.x["before"]["spot"]["end"] = at(20700)
        self.assertRaises(ValueError,self.validate)
        self.x = sample(T)
        self.x["bars"]["spot"]["begin"] = at(18001)
        self.assertRaises(ValueError,self.validate)

    def test_monotonic_deadline(self):
        self.x["after"]["spot"]["end"] = at(21500)
        self.x["after"]["spot"]["end"][1] += 99
        self.x["done"] = at(22500)
        self.assertRaises(ValueError,self.validate)

    def test_cross_group_reversal(self):
        self.x["bars"]["spot"]["end"][1] += 80
        self.x["ready"] = at(18650)
        self.assertRaises(ValueError,p.timeline,ORIGIN,[self.x])

    def test_maximum_spread_across_slots(self):
        y = sample(T+p.M)
        for z,offset in [(self.x,70),(y,-31)]:
            for key in ("before","bars","after"):
                for row in z[key].values():
                    for at_key in ("begin","end"):
                        row[at_key][1] += offset
            for key in ("ready","done"):
                z[key][1] += offset
            p.timeline(ORIGIN,[z])
        self.assertRaises(ValueError,p.timeline,ORIGIN,[self.x,y])

    def test_latest_safe_finish(self):
        self.x["done"] = at(59849)
        self.assertEqual(self.validate()["spare_ms"],1)
        self.x["done"] = at(59850)
        self.assertRaises(ValueError,self.validate)

    def test_first_request_not_just_visible(self):
        for i in self.x["before"].values():
            i.update(begin=at(15000),end=at(15100),body=dict(serverTime=T+14300))
        for i in self.x["bars"].values():
            i.update(begin=at(15100),end=at(16300))
        self.assertRaises(ValueError,self.validate)

    def test_transport_retry_blocked(self):
        import asyncio
        calls = []
        async def fake(req):
            calls.append(req)
            raise ConnectionError()
        once = p.one_attempt()
        self.assertRaises(ConnectionError,asyncio.run,once(1,fake))
        self.assertRaises(ValueError,asyncio.run,once(2,fake))
        self.assertEqual(calls,[1])

    def test_wrong_candle_or_missing_source(self):
        for i,v in [(0,T),(6,T),(10,"2000"),(2,"99"),(8,True)]:
            self.x = sample(T)
            self.x["bars"]["perp"]["body"][0][i] = v
            self.assertRaises(ValueError,self.validate)
        self.x["bars"].pop("perp")
        self.assertRaises(ValueError,self.validate)

    def test_second_bar(self):
        self.x["bars"]["spot"]["body"] *= 2
        self.assertRaises(ValueError,self.validate)

    def test_late_witness(self):
        self.proof["at"] = T+60000
        self.assertRaises(ValueError,self.validate)

    def test_source_not_claimed_verified(self):
        self.frame["card"]["spot"][-1] = "verified"
        self.proof["decision"] = p.digest(self.frame)
        self.assertRaises(ValueError,self.validate)

    def test_duplicates(self):
        for line in ('{"a":1,"a":2}', '[NaN]', '[Infinity]'):
            self.assertRaises(ValueError,strict_json,line)

    def test_recompute_and_tail_loss(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            d = fixture(base)
            with patch.object(p.record,"millis",return_value=T+8*p.M):
                anchor, stats = p.reconstruct(base)
                self.assertEqual(stats["certified"],0)
                self.assertEqual(set(anchor),{"count","version","sha256","first_ms","last_ms"})
                self.assertEqual(p.reconstruct(base,anchor["sha256"])[0],anchor)
                self.assertRaises(ValueError,p.reconstruct,base,"0"*64)
                for part in ("decisions","receipts"):
                    (d/part/str(T+4*p.M)).unlink()
                self.assertRaises(ValueError,p.reconstruct,base)

    def test_changed_source_even_if_amounts_same(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            fixture(base)
            with patch.object(p.record,"millis",return_value=T+8*p.M):
                anchor = p.reconstruct(base)[0]["sha256"]
                f = base/str(T+2*p.M)
                x = p.record.read(f)
                x["bars"]["perp"]["body"][0][2] = "103"
                f.write_bytes(p.encoded(x))
                self.assertRaises(ValueError,p.reconstruct,base,anchor)

    def test_no_reuse(self):
        import asyncio
        with TemporaryDirectory() as tmp:
            self.assertRaises(ValueError,asyncio.run,p.collect(Path(tmp).resolve()))
