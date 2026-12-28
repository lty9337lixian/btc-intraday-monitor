import unittest
from decimal import Decimal as D
from monitor.phase6i.quality import affected,bucket,checks
from monitor.phase6i.base import M
from .test_sampling import event


class Reconciliation(unittest.TestCase):
    def test_tied_times_and_tick_order(self):
        v,gaps=bucket([event(t,i,str(price).encode()) for i,(price,t) in enumerate(
            [(12,2),(20,2),(6,13),(13,32),(11,M)],1)])
        self.assertEqual(v[0],[12,20,6,13,4])
        self.assertEqual(v[M],[11,11,11,11,1])
        self.assertEqual(gaps,[])

    def test_grid_edge(self):
        self.assertEqual(affected([(2000,2600)],{0:"stale"}),({0},set()))
        self.assertEqual(affected([(1999,2600)],{0:"id_gap"}),({0},{0}))
        self.assertRaises(ValueError,affected,[(1999,2600)],{0:"chosen"})

    def test_cross_boundary(self):
        self.assertEqual(affected([(59999,60000)],{50000:"chosen",60000:"id_gap"}),
                         ({0,M},{M}))
        self.assertEqual(affected([(0,100)],{0:"unbracketed"}),({0},set()))

    def test_count_gap_once(self):
        _,g=bucket([event(101,1),event(200,4),event(901,6)])
        self.assertEqual(affected(g,{0:"id_gap"}),({0},{0}))
        self.assertEqual(len(g),2)

    def test_reject_modified_calendar_before_aggregating(self):
        from monitor.phase6i import inputs,quality
        from unittest.mock import patch
        with patch.object(inputs,"GRID","a"*64),patch.object(inputs,"checked") as inspect:
            self.assertRaises(ValueError,quality.run,True)
            inspect.assert_not_called()

    def test_reject_repeated_times(self):
        from monitor.phase6i import inputs
        from unittest.mock import patch
        bad=b"ms\n"+b"1\n"*69120
        with patch.object(inputs,"locked",return_value=bad):
            self.assertRaisesRegex(ValueError,"duplicate",inputs.calendar)

    def test_bad_price(self):
        for p in (b"NaN",b"Infinity",b"0",b"-0.1"):
            self.assertRaises(ValueError,bucket,[event(1000,1,p)])
        checks()
