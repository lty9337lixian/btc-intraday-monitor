import csv,io,math
from unittest import TestCase
from monitor.phase6d.flow import *
from monitor.phase6d.flow_report import export,report
from .test_daily import one
from .test_input import S


def tape(n,missing=()):
    rows={}
    for i in range(1,n+1):
        if i in missing:continue
        t=FIRST+i*M
        r=one(t)
        r[5][1]=str(100+i)
        r[5][2]=str(101+i)
        r[4]=sum(1 for j in range(max(1,i-1440),i) if j not in missing)
        r[2],r[3]=('warming',None) if r[4]<1426 else ('normal','100')
        rows[t]=r
    return rows


def tag(r,k='buy'):
    r[2]=k
    r[5][5]='150' if k=='buy' else '-150'
    return r


class Flow(TestCase):
    def test_window_before_today(self):
        a=tape(1445)
        self.assertEqual(recheck(a),1445)
        a[FIRST+1445*M][3]='99'
        with self.assertRaises(ValueError):recheck(a)

    def test_late_history(self):
        a=tape(5)
        a[FIRST+M][1]=FIRST+2*M+15001
        a[FIRST+2*M][4]=0
        self.assertEqual(recheck(a),5)

    def test_precise_endpoints(self):
        a=tape(70)
        t=FIRST+M
        case=path(a,t,60)
        self.assertAlmostEqual(case['direction'],(163/103-1)*10000)
        self.assertAlmostEqual(case['rv'],math.sqrt(sum(math.log((i+1)/i)**2 for i in range(103,163)))*10000)
        self.assertEqual(path(a,t,60,-1)['direction'],-case['direction'])
        end=t+62*M
        self.assertEqual(path(a,t,60,1,end+15004)['state'],'pending')
        self.assertEqual(path(a,t,60,1,end+15005),case)
        del a[t+33*M]
        self.assertEqual(path(a,t,60)['state'],'missing')
        self.assertEqual(path(a,t,15)['state'],'scored')

    def test_cooldown_boundary_and_no_lookahead(self):
        a=tape(1565)
        for i in (1430,1450,1489,1490,1550):tag(a[FIRST+i*M])
        a[FIRST+1550*M][1]=FIRST+1551*M
        log=events(a,{})
        self.assertEqual([x['status'] for x in log],['入选','冷却','冷却','入选','迟到'])
        self.assertTrue(all(x['spot']=='缺失' and x['oi_pct'] is None and x['book']=='无记录' for x in log))
        a[FIRST+1460*M][5][1]='10000'
        other=events(a,{})
        self.assertNotEqual(other[0]['outcomes'],log[0]['outcomes'])
        self.assertEqual([{k:v for k,v in e.items() if k!='outcomes'} for e in log],
                         [{k:v for k,v in e.items() if k!='outcomes'} for e in other])

    def test_missing_event_cooldown_chain(self):
        a=tape(1700,missing=(1500,))
        for i in (1550,1595,1630,1691):
            tag(a[FIRST+i*M])
        log=events(a,{})
        self.assertEqual([e['ambiguous'] for e in log],[True,True,True,False])
        self.assertFalse(log[2]['prior_gap'])
        self.assertTrue(log[2]['uncertain'])
        self.assertFalse(log[3]['uncertain'])

    def test_source_not_available(self):
        a=tape(66)
        a[FIRST+M][1]=FIRST+100*M
        self.assertEqual(path(a,FIRST+M,5,asof=FIRST+90*M)['state'],'pending')

    def test_missing_zero_flat(self):
        a=tape(68,missing=(2,))
        r=tag(a[FIRST+3*M],'sell')
        r[6]=[5,'100','100','250','125','0','aggregate']
        r.append([[0,0,0,'100'],[0,0,0,'90'],[0,0,0,'0']])
        x=events(a,{})
        self.assertTrue(x[0]['uncertain'])
        self.assertEqual([x[0][k] for k in ('spot','oi','funding')],['持平','减仓','零'])
        self.assertEqual(summarize(x)['negative'],1)
        self.assertIsNone(summarize([])['win_pct'])
        a[FIRST+5*M][5][0]=0
        result=events(a,{})
        self.assertEqual(summarize(result)['unscored'],1)
        self.assertIsNone(summarize(result)['mean'])
        self.assertEqual(len(list(csv.reader(io.StringIO(export(result))))),2)
