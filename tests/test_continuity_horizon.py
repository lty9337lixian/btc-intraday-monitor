import unittest
from monitor.phase5f.horizon import envelope, runway, STRESS, MINUTES, GIB, MIB
from tests.test_continuity_planning import observation


class Horizon(unittest.TestCase):
    def test_no_double_charge_or_wal_credit(self):
        r=observation(1000)
        sizes=r["sizes"]
        a=envelope(r["free"],sizes,r["raw"])
        self.assertTrue(a["approximate_5g"])
        self.assertEqual(a["single_margin"],int(1.875*GIB))
        self.assertEqual(a["joint_margin"],int(.875*GIB)-8*MIB)
        b=envelope(r["free"]-GIB,sizes,r["raw"],allocated=GIB)
        self.assertEqual(a["joint_margin"],b["joint_margin"])
        c=envelope(r["free"],sizes,r["raw"],main=dict(sizes,trades=2*GIB-MIB))
        self.assertEqual(c["joint_margin"],a["joint_margin"])
        self.assertEqual(c["floor_g"],a["floor_g"]+MIB)
        self.assertEqual(c["scratch_left"],a["scratch_left"]-MIB)
        self.assertFalse(c["approximate_5g"])
        for kw in [dict(allocated=3*GIB),dict(main={}),dict(main=dict(sizes,review=GIB))]:
            with self.assertRaises(ValueError):envelope(r["free"],sizes,r["raw"],**kw)

    def test_first_pressure_and_overlap(self):
        r=observation(1000)
        v=runway(r,STRESS)
        self.assertFalse(v["live_permission"])
        self.assertEqual(v["minutes_to_8_gib"],4608)
        self.assertEqual(v["overlap_plus_day_bytes"],1152*MIB)
        self.assertEqual(v["minutes_to_5f_free_guard"],round(1.875*1024*MINUTES/300))
        self.assertLess(v["joint_after_overlap_and_day"],0)
        self.assertEqual(runway(dict(r,raw=8*GIB),STRESS)["overlap_plus_day_bytes"],640*MIB)
        self.assertIsNone(runway(dict(r,free=500*GIB),STRESS)["minutes_to_5f_free_guard"])
        for low in [1,13*GIB+128*MIB]:
            self.assertEqual(runway(dict(r,free=low),STRESS)["minutes_to_5f_free_guard"],0)
        with self.assertRaises(ValueError):runway(r,dict(STRESS,raw=0))

    def test_fractional_overlap_does_not_hide_excess(self):
        row=dict(observation(1000),raw=6*GIB+13*MIB//8)
        v=runway(row,dict(STRESS,raw=2560*MIB+MIB//4))
        self.assertEqual(v["secondary_cap_excess"],MIB//4)
