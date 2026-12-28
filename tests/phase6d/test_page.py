from unittest import TestCase
from html.parser import HTMLParser
from monitor.phase6d.daily import *
from monitor.phase6d.view import daypage,chart
from .test_daily import one


class Page(TestCase):
    def test_cutoff_and_empty(self):
        t=FIRST+M
        row=one(t)
        row[6]=[0,'101','101','0','0','0','aggregate']
        row[2]='buy'
        row[3]='90'
        rows={t:row}
        early=dayview(rows,{},FIRST,asof=t)
        with self.assertRaises(ValueError):daypage([early],rows)
        d=dayview(rows,{},FIRST)
        self.assertEqual((d['spot']['empty'],d['spot']['unknown'],d['missing']),(1,0,1439))
        self.assertIn('<td>—</td><td>无成交</td>',daypage([d],rows))

    def test_navigation_static(self):
        t=FIRST+M
        r=one(t)
        r[2]='buy'
        r[3]='90'
        rows={t:r,t+2*M:one(t+2*M)}
        h=daypage(timeline(rows,{}),rows)
        HTMLParser().feed(h)
        self.assertEqual(h.count('<article '),11)
        self.assertIn('href="#d2026-12-15"',h)
        self.assertIn('id="d2026-12-15"',h)
        self.assertNotIn('script',h)
        self.assertNotIn('https:',h)
        self.assertIn('12-15 00:01:15.005',h)
        self.assertIn('仅汇总',h)
        self.assertIn('缺失',h)
        self.assertIn('当日没有可用',h)
        self.assertIn('M84.0 100.0 M',chart(rows,FIRST))
