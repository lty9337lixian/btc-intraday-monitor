import unittest
from unittest.mock import patch
from pathlib import Path
import tempfile
from monitor.phase5f import planning as plan
from monitor.phase5e import build
from monitor.phase5f.wire import GIB,MIB


def observation(now):
    return dict(ms=now,free=15*GIB,raw=6*GIB,sizes=dict(review=GIB//2,record=GIB//2,trades=2*GIB))


class Planning(unittest.TestCase):
    def test_no_parent_zip_and_input_identity(self):
        self.assertTrue(build.ARCHIVE.is_relative_to(build.BASE))
        v=plan.versions()
        self.assertEqual((v["original_files"],v["same_candidate_files"]),(50,56))
        self.assertEqual(len(v["changed_in_5e"]),11)
        self.assertIn("monitor/decision.py",v["local_only"])
        with patch.object(build,"ARCHIVE_SHA","f"*64),self.assertRaises(ValueError):
            build.original()

    def test_time_pressure_and_no_growth(self):
        first=observation(1000000)
        last=observation(1000000+plan.DAY)
        out=plan.forecast(first,last)
        self.assertIsNone(out['days_to_gate']['review']['measured'])
        self.assertEqual(out['days_to_gate']['raw']['stress'],3.2)
        self.assertEqual(out['protected_bytes'],11*GIB)
        self.assertEqual(out['room_after_largest_snapshot_gib'],1.875)
        keep,more=out['scenarios'][:2]
        self.assertAlmostEqual(more['growth_gib']-keep['growth_gib'],16.75,places=2)
        self.assertGreater(keep['extra_gib'],keep['growth_gib']+keep['scratch_gib']-8)
        self.assertGreater(keep['minimum_caps_gib']['trades']*GIB,2*GIB+(180*30+42)*MIB)
        self.assertEqual(out["scenarios"][-1]["over_8gib"],["trades"])
        with self.assertRaises(ValueError):plan.forecast(first,first)
        last['raw']-=1
        with self.assertRaises(ValueError):plan.forecast(first,last)
        last['ms']+=2*plan.DAY
        with self.assertRaises(ValueError):plan.forecast(first,last)

    def test_current_margins_and_sustained_growth(self):
        first,last=observation(1000000),observation(1000000+plan.DAY)
        last['sizes']['review']=GIB-42*MIB
        last['raw']+=900*MIB
        out=plan.forecast(first,last)
        self.assertEqual(out['stress_mib_day']['raw'],900)
        self.assertEqual(out['days_to_gate']['review']['stress'],0)
        self.assertGreater(out['scenarios'][-1]['extra_gib'],out['scenarios'][0]['extra_gib'])

    def test_paused_is_zero_and_transport_limit(self):
        first,last=observation(1000000),observation(1000000+plan.DAY)
        last['raw']=first['raw']=8*GIB
        self.assertEqual(plan.forecast(first,last)['days_to_gate']['raw']['measured'],0)
        last['sizes']['trades']=first['sizes']['trades']=8*GIB-180*30*MIB
        self.assertEqual(plan.forecast(first,last)['scenarios'][0]['over_8gib'],[])
        last['sizes']['trades']+=1
        self.assertEqual(plan.forecast(first,last)['scenarios'][0]['over_8gib'],['trades'])
