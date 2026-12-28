from unittest import TestCase
from monitor.phase6d.daily import *
from .test_input import P,S


def one(t,net='100'):
    return [t,t+15005,'normal','101',1440,P[:5]+[net,'verified'],S]


class Days(TestCase):
    def test_dates_and_tail(self):
        a=DEC20
        rows={i:one(i) for i in (a,a+M,a+DAY6,a+DAY6+M)}
        v=dayview(rows,{},a)
        self.assertEqual((v['day'],v['shown'],v['missing']),('2026-12-20',2,1438))
        self.assertEqual(v['perp']['net'],'200')
        self.assertIsNone(v['spot']['net'])
        self.assertIsNone(v['book_complete'])
        self.assertIsNotNone(v['perp']['change_pct'])
        self.assertEqual(dayview(rows,{},a+DAY6)['shown'],1)
        with self.assertRaises(ValueError):dayview(rows,{},a-1)

    def test_visibility_and_missing_ends(self):
        t=FIRST+M
        d={t:one(t),t+M:one(t+M)}
        self.assertEqual(dayview(d,{},FIRST,asof=t+15004)['shown'],0)
        v=dayview(d,{},FIRST,asof=t+15005)
        self.assertEqual((v['shown'],v['due'],v['not_due'],v['missing']),(1,1,1439,0))
        self.assertIsNone(v['perp']['change_pct'])
        self.assertEqual(v['perp']['net'],'100')
        d[t+M]=one(t+M,'999')
        self.assertEqual(dayview(d,{},FIRST,asof=t+15005),v)
        self.assertEqual(dayview({}, {}, FIRST)['missing'],1440)

    def test_overlap(self):
        r={FIRST:one(FIRST)}
        self.assertEqual(add_rows(r,[one(FIRST)]),1)
        with self.assertRaises(ValueError):add_rows(r,[one(FIRST,'0')])

    def test_research_protocol(self):
        check_protocol()
        self.assertEqual(len(timeline({},{})),11)
        self.assertTrue(all(d['shown']==0 and d['events']==0 and d['missing']==1440 for d in timeline({},{})))

    def test_invalid_input_hash(self):
        with self.assertRaises(ValueError):locked(DOC/'PROTOCOL.md','f'*64,50000)
