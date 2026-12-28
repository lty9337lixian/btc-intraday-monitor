"""Offline adversarial checks for comparison with sealed public BTC days."""
from datetime import date
from decimal import Decimal
import unittest
from unittest.mock import patch

from monitor.backfill import day_start
from docs.runbooks.peak_20261220.daily_scan import scan
from docs.runbooks.peak_20261220.daily_check import compare,history
from docs.runbooks.peak_20261220.identity import paired
from docs.runbooks.peak_20261220.compare import check_counts

DAY=date(2026,12,14)
START=day_start(DAY)


def day(indices):
    for i in indices:
        yield 1+i+(i>=30),START+i*60000,[b"",b"20.13",b"0.001",b"",b"",b"true" if i%2 else b"false"]


class TestPair(unittest.TestCase):
    def test_gap_shared_by_neighbors_and_buy_side(self):
        s=scan(DAY,day(range(1440)))
        self.assertEqual(s["gaps"],[[31,31,START+29*60000,START+30*60000]])
        self.assertEqual(Decimal(s["rows"][29][5]),0)
        self.assertEqual(Decimal(s["rows"][30][5]),Decimal("0.02013"))
        for i in (29,30):
            row=s["rows"][i]
            before,after=s["rows"][i-1],s["rows"][i+1]
            t=row[0]
            proof=dict(end=t+60000,left=before[2],right=after[1],count=1,skipped=1)
            bar=[t]+["20.13"]*4+["0.001",t+59999,"0.02013",1,row[7],row[5]]
            self.assertEqual(compare(row,before,after,proof,bar),1)
            for k in ("count","left","right","skipped","end"):
                with self.assertRaises(ValueError):
                    compare(row,before,after,dict(proof,**{k:proof[k]+1}),bar)
            for k in (1,2,3,4,5,7,8,9,10):
                changed=bar.copy()
                changed[k]=123
                with self.assertRaises(ValueError):
                    compare(row,before,after,proof,changed)

    def test_missing_minute_and_missing_day_tail(self):
        for i in (0,700,1439):
            with self.assertRaises(ValueError):
                scan(DAY,day(j for j in range(1440) if j!=i))

    def test_equal_count_and_sums_do_not_prove_identities(self):
        old=[(k,START+j,Decimal(100),Decimal(1),False) for j,k in enumerate((1,2,4,5))]
        proof={"skipped":1,"state":"jump_equal"}
        result=paired(START+60000,proof,old,old)
        self.assertEqual(result["shared_absent_ranges"],[[3,3]])
        for k,value in enumerate((3,START+9,Decimal("100.1"),Decimal("1.1"),True)):
            changed=old.copy()
            row=list(changed[1])
            row[k]=value
            changed[1]=tuple(row)
            with self.assertRaises(ValueError):
                paired(START+60000,proof,old,changed)

    def test_corrupt_cache_and_duplicate_sample_count_fail_closed(self):
        with patch("pathlib.Path.read_bytes",return_value=b'{"counts":[[0,1],[0,10001]]}'):
            with self.assertRaises(ValueError):
                check_counts({"one":{"start":0,"stop":60000}})
            with self.assertRaises(ValueError):
                history()
