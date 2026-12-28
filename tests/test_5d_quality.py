from copy import deepcopy
import json
from unittest import TestCase,skipUnless
from monitor.phase5d.quality import original,assess,incident,digest,M
from monitor.phase5d.candidate import BASE
from docs.runbooks.check_20261220 import audit
from docs.runbooks.peak_20261220 import daily_check as old

AT=1798104000000


@skipUnless(old.CACHE.is_file(),"local authenticated exports required")
class QualityTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.saved=old.minutes()
        cls.daily=old.history()[0]
        cls.bars=audit.public()["perp"]
        report=json.loads((BASE/"docs/runbooks/peak_20261220/daily.json").read_bytes())
        cls.raw={row["start"]:row for row in report["exact_trades"]["minutes"]}

    def inputs(self,t=1797287580000):
        x=deepcopy(self.saved[t])
        return [original(x["card"]),x["revision"]["perp"],
                deepcopy([self.daily[t-M],self.daily[t],self.daily[t+M]]),deepcopy(self.bars[t])]

    def test_two_identical_raw_minutes_and_separate_skips(self):
        for t,receipt in self.raw.items():
            inputs=self.inputs(t)
            base=assess(*inputs,audited=AT)
            self.assertEqual(base.classification,"aggregate_only")
            result=assess(*inputs,audited=AT,exact=receipt)
            self.assertEqual(result.classification,"shared_absent_ids" if receipt["skipped"] else "raw_match")
            self.assertEqual(result.first.first,receipt["original_state"])
            self.assertEqual(result.first.grade,"aggregate" if receipt["skipped"] else "verified")

    def test_first_displayed_count_is_not_the_tape(self):
        args=self.inputs(1797376920000)
        row=assess(*args,audited=AT)
        before=row.at(row.first.visible)["original"]
        self.assertEqual((before["state"],before["count"],before["tape_count"]),("different",9838,10050))
        self.assertEqual(row.at(AT)["retrospective"]["count"],10050)
        self.assertEqual(row.at(AT)["original"],before)
        card=deepcopy(self.saved[1797376920000]["card"])
        card["markets"]["perp"]["count"]=10050
        card["sha256"]=digest({k:v for k,v in card.items() if k not in ("sha256","visible")},ordered=True)
        with self.assertRaises(ValueError):original(card)

    def test_all_published_counts_and_both_denominators(self):
        counts=[]
        tape=[]
        for x in self.saved.values():
            first=original(x["card"])
            market=x["card"]["markets"]["perp"]
            self.assertEqual(first.count,market.get("count"))
            self.assertEqual(first.tape_count,(market.get("check") or {}).get("count"))
            if first.count is not None:counts.append(first.count)
            if first.tape_count is not None:tape.append(first.tape_count)
        self.assertEqual((len(counts),len(tape),sum(counts),sum(tape)),(8751,8751,39567662,39569750))
        self.assertEqual(sum(k>=10000 for k in counts),627)

    def test_asof_no_upgrade(self):
        inputs=self.inputs()
        row=assess(*inputs,audited=AT,exact=self.raw[1797287580000])
        self.assertIsNone(row.at(row.first.visible-1))
        before=row.at(row.first.visible)
        self.assertIsNone(before["retrospective"])
        self.assertEqual(before,row.at(AT-1))
        after=row.at(AT)
        self.assertEqual(after["original"],before["original"])
        after["original"]["state"]="tamper"
        self.assertEqual(row.at(AT)["original"],before["original"])
        with self.assertRaises(ValueError):assess(*inputs,audited=row.first.visible)

    def test_reject_replayed_or_fabricated_identity(self):
        for proof in (self.raw[1797261420000],dict(self.raw[1797287580000],skipped=0),
                      dict(self.raw[1797287580000],fields_match=False)):
            with self.assertRaises(ValueError):assess(*self.inputs(),audited=AT,exact=proof)

    def test_source_binding_and_visibility(self):
        for mutation in (dict(sources=["poll"]),dict(sources=["ws","ws"]),dict(sources={"ws":1}),
                         dict(sources=["ws","poll"]),dict(max_ready=-9),dict(max_ready=1797287580000+M)):
            values=self.inputs()
            values[1]["proof"].update(mutation)
            with self.assertRaises(ValueError):assess(*values,audited=AT)
        for field in ("ready","checked","received"):
            card=deepcopy(self.saved[1797287580000]["card"])
            card["markets"]["perp"][field]=card["visible"]+1
            card["sha256"]=digest({k:v for k,v in card.items() if k not in ("sha256","visible")},ordered=True)
            with self.assertRaises(ValueError):original(card)

    def test_pending_bar_has_no_tape(self):
        card=deepcopy(self.saved[1797287580000]["card"])
        market=card["markets"]["perp"]
        del market["check"],market["checked"]
        market["reason"]="pending"
        card["sha256"]=digest({k:v for k,v in card.items() if k not in ("sha256","visible")},ordered=True)
        view=original(card)
        self.assertEqual((view.first,view.count,view.tape_count,view.sources),("pending",68674,None,None))

    def test_bad_sources_stop(self):
        for fault in (lambda x:x[1]["proof"].update(digest="a"*64),
                      lambda x:x[1]["proof"].update(skipped=True),
                      lambda x:x[1]["proof"].update(state="matched"),
                      lambda x:x[1]["proof"].update(sources=[]),
                      lambda x:x[1]["proof"].update(differences=["0"]*4+[".01"]),
                      lambda x:x[2][0].__setitem__(2,10),lambda x:x[2][1].__setitem__(4,"1.5"),
                      lambda x:x[3].__setitem__(8,10)):
            values=self.inputs()
            fault(values)
            with self.assertRaises(ValueError):assess(*values,audited=AT)

    def test_unavailable_and_late_differences_stay_in_first(self):
        for state in ("different","unavailable"):
            t=next(t for t,x in self.saved.items() if
                   ((x["card"]["markets"]["perp"].get("check") or {}).get("state","unavailable")==state))
            x=assess(*self.inputs(t),audited=AT)
            first=x.at(AT)["original"]
            self.assertEqual(first["state"],state)
            if state=="unavailable":
                self.assertIsNone(first["count"])
                self.assertIsNone(first["skipped"])
            self.assertEqual(x.classification,"aggregate_only")

    def test_absent_day_or_broken_publication(self):
        args=self.inputs()
        args[2]=None
        self.assertEqual(assess(*args,audited=AT).classification,"unverified")
        with self.assertRaises(ValueError):assess(*args,audited=AT,exact=self.raw[1797287580000])
        card=deepcopy(self.saved[1797287580000]["card"])
        card["markets"]["perp"]["grade"]="verified"
        with self.assertRaises(ValueError):original(card)

    @skipUnless((BASE/"runtime/phase5d_20261224/incident.json").is_file(),"local incident required")
    def test_separate_incident_no_backfill(self):
        self.assertIsNone(incident(AT-1,AT))
        row=incident(AT,AT)
        self.assertEqual((row["classification"],row["missing"]),("confirmed_shortfall",2147))
        self.assertIsNone(row["original"])
        self.assertEqual(row["recovered_individuals"],0)
