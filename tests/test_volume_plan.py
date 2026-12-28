import json
from unittest import TestCase
from monitor.phase5f import volume_plan as v


def reading():
    r=json.loads(v.HISTORY.read_text())["last_reading"]
    return dict(observed=r,disk=dict(readonly=True,total=40*v.GIB,fs="ext2/ext3",
                                      main=r["main"],same_scratch_device=True))


class Budget(TestCase):
    def test_least_increment_every_boundary(self):
        for total in (0,7*v.GIB,35*v.GIB-1,35*v.GIB,35*v.GIB+1,48*v.GIB):
            for free in (0,total//2,total):
                for cost in (0,1,101,9*v.GIB-1,11*v.GIB,40*v.GIB+17):
                    x=v.minimum(free,total,cost)
                    self.assertGreater(free+x-cost,v.protected(total+x))
                    if x:self.assertLessEqual(free+x-1-cost,v.protected(total+x-1))

    def test_history_is_never_reclaimed(self):
        result=v.plan(reading())
        self.assertEqual(result["actions"],[])
        self.assertEqual(len(result["scenarios"]),8)
        for r in result["scenarios"]:
            for k,t in result["current_bytes"].items():
                self.assertGreaterEqual(r["projected_bytes"][k],t)
                self.assertGreaterEqual(r["retained_budget_gib"][k]*v.GIB,r["projected_bytes"][k])
            if not r["continuous"]:self.assertEqual(r["retained_budget_gib"]["raw"],8)
            if r["days"]==90:self.assertIn("trades",r["single_file_incompatible"])
            self.assertEqual(r["min_root_increase_gib"],min(n for n in range(1000)
                if result["free_bytes"]+n*v.GIB-r["total_increment_with_scratch_bytes"]>
                v.protected(result["volume_bytes"]+n*v.GIB)))

    def test_bad_source_fails(self):
        for target,key,bad in (("observed","pid",0),("observed","free",100*v.GIB),
                               ("disk","same_scratch_device",False),("disk","readonly",False)):
            d=reading()
            d[target][key]=bad
            with self.assertRaises(ValueError):v.plan(d)

    def test_paused_overquota_and_negative_growth_not_credited(self):
        d=reading()
        d["observed"]["ms"]+=60000
        d["observed"]["raw"]=8*v.GIB+1
        d["observed"]["sizes"]["trades"]=100
        d["disk"]["main"]["trades"]=98
        result=v.plan(d)
        self.assertEqual(result["stressed_mib_day"]["trades"],180)
        self.assertTrue(all(x["growth_bytes"]["raw"]==0 for x in result["scenarios"] if not x["continuous"]))

    def test_time_and_volume_conflicts(self):
        for dt,dr in ((-1,0),(0,1),(1,-1),(60000,-250*v.MIB)):
            d=reading()
            d["observed"]["ms"]+=dt
            d["observed"]["raw"]+=dr
            with self.assertRaises(ValueError):v.plan(d)
        d=reading()
        d["disk"]["total"]=d["observed"]["free"]
        with self.assertRaises(ValueError):v.plan(d)

    def test_filesystem_yield(self):
        p=v.plan(reading())
        for result in p["scenarios"]:
            need=result["total_increment_with_scratch_bytes"]
            n=result["root_addition_at_95_gib"]
            def allowed(i):
                return p["free_bytes"]+95*i*v.GIB//100-need>v.protected(p["volume_bytes"]+i*v.GIB)
            self.assertTrue(allowed(n))
            self.assertFalse(allowed(n-1))
            self.assertEqual(v.provision(p["free_bytes"],p["volume_bytes"],need,100),
                             result["min_root_increase_gib"])
        with self.assertRaises(ValueError):v.provision(0,0,1,20)
