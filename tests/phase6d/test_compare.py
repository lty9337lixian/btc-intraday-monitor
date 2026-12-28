from unittest import TestCase
from math import sqrt,log,fsum
from monitor.phase6d.compare import *
from monitor.phase6d.flow import path


def fixture(first=START,span=1,tags=(),invalid=()):
    for i in range(-1439,1440*span+63):
        t=first+i*M
        yield t, None if i in invalid else (100+i/1000,100+i/1000+(1 if i in tags else 0),
                                           10 if i in tags else 1)


class AlertReplay(TestCase):
    def test_rank_excludes_current(self):
        p=Percentile()
        for i in range(1426):self.assertIsNone(p.compare(1))
        self.assertFalse(p.compare(1))
        self.assertTrue(p.compare(2))
        for k in range(1440):p.compare(None)
        self.assertIsNone(p.compare(3))

    def test_midnight_limits(self):
        a=Rule()
        self.assertEqual(a.allow(0,START+1440*M),'sent')
        self.assertEqual(a.allow(1,START+1499*M),'cooling')
        self.assertEqual(a.allow(1,START+1500*M),'sent')
        for j in (1560,1620):self.assertEqual(a.allow(1,START+j*M),'sent')
        self.assertEqual(a.allow(1,START+1680*M),'budget')

    def test_replay_and_omitted_tail(self):
        end=START+DAY6
        db=list(fixture(tags=[1,2,61,121,181]))
        d,e,m,p=select(iter(db),START,START,end)
        self.assertEqual(d[0]['flow'],dict(candidates=5,sent=3,scored=0,hits=0,budget=1,cooling=1))
        self.assertEqual(d[0]['price'],d[0]['flow'])
        with self.assertRaises(ValueError):select(iter(db[:-1]),START,START,end)
        with self.assertRaises(ValueError):select(iter(db[:7]+db[8:]),START,START,end)
        x=replay(iter(db),START,START,end,threshold=0)
        self.assertEqual(x['summary']['diff'],0)
        self.assertEqual(x['summary']['flow']['hits'],3)

    def test_missing_future_never_reopens_budget(self):
        t=[60,120,180,240]
        def run(bad):
            return replay(fixture(tags=t,invalid=bad),START,START,START+DAY6,threshold=1)
        a,b=run([]),run([80])
        self.assertEqual([(x['t'],x['rule']) for x in a['events']],[(x['t'],x['rule']) for x in b['events']])
        r=b['summary']
        self.assertEqual([r[k]['unevaluable'] for k in NAMES],[1,1])
        self.assertEqual(r['bounds'],[0,0])
        self.assertEqual(r['shared_unknown'],1)
        self.assertEqual(r['flow']['scored'],2)
        self.assertEqual(r['flow']['budget'],1)

    def test_overlapping_missing_times(self):
        d=day_record(START)
        e=[]
        for key,ts in [('flow',[60,120,240]),('price',[60,180])]:
            d[key].update(candidates=len(ts),sent=len(ts))
            e.extend(dict(rule=key,t=START+t*M,rv=None) for t in ts)
        r=summary([d],e)
        self.assertEqual(r['shared_unknown'],1)
        self.assertEqual(r['bounds'],[-1,2])

    def test_outcome_path_and_strict_p75(self):
        prices=[100+i for i in range(200)]
        v=future(squares(prices),0)
        self.assertAlmostEqual(v,sqrt(fsum(log(x/(x-1))**2 for x in range(103,163)))*10000)
        prices[34]=float('nan')
        self.assertIsNone(future(squares(prices),0))
        with self.assertRaises(ValueError):future(squares([1]*62),0)
        self.assertEqual(calibrate(squares([1]*241),241)['due'],2)
        self.assertEqual(calibrate(squares([1]*242),242)['due'],3)
        v=calibrate(squares([1]*242+[1e15]*100),242)
        self.assertEqual(v['p75'],0)
        d=[day_record(START)]
        score(d,[],[1],[100]*63,0,squares([100]*63),0)
        self.assertEqual(d[0]['high'],0)

    def test_actual_availability(self):
        src=list(fixture(tags=[1,2]))
        rows={t:[t,t+16000,'buy' if t in (START+M,START+2*M) else 'normal'] for t,v in src}
        rows[START+M][1]=START+2*M
        d,e,m,p=select(src,START,START,START+DAY6,rows)
        self.assertEqual(d[0]['late'],1)
        self.assertEqual(m[0],0)
        self.assertEqual(e[0]['t'],START+2*M)

    def test_no_signed_imputation(self):
        r=summary([day_record(START)],[])
        self.assertIsNone(r['flow']['precision'])
        self.assertIsNone(r['flow']['cost_means']['5'])
        self.assertIsNone(r['price']['recall'])
        self.assertEqual(r['diff'],0)

    def test_calendar_start_and_last_minute(self):
        s=fixture(first=START,span=2,tags=[1440,1441,1500,2880])
        r=replay(s,START,START,START+2*DAY6,threshold=0)
        self.assertEqual([a['flow']['sent'] for a in r['days']],[1,2])
        self.assertEqual([a['flow']['scored'] for a in r['days']],[1,2])
        self.assertEqual(r['events'][-1]['t'],START+2*DAY6)
