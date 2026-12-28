"""No SSH. The only simulated writer runs in the isolated test fixtures."""
import io
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from monitor.phase5f import watch,trial,cold,wire,db,remote

T=1800000000000
B="f"*64


def row(i):
    end=T+(i//3)*60000
    return dict(binding=B, ms=T+20000+i*20000,valid=60,backlog=[0,2],load=.1,
                free=20*wire.GIB,sizes={"review":100,"record":100,"trades":100},raw=500,
                cards=[[t,t+15010,t+15003] for t in (end,end-60000,end-120000)])


class FieldGuard(unittest.TestCase):
    def setUp(self):
        self.rows=[row(i) for i in range(31)]
        root=Path(self.enterContext(TemporaryDirectory())).resolve()
        self.store=cold.Store(root/'test')
        self.enterContext(patch.object(cold,'timestamp',return_value=self.rows[-1]['ms']+2000))

    def test_compiled_guard_does_not_leak(self):
        for task in ['db','pair','raw','watch']:
            b=cold.payload(task,[],tracking=B)
            self.assertIn(b'WATCH_BINDING=',b)
            self.assertIn(b'check_owner(self.ident)',b)
            self.assertIn(b'    protect()',b)
            self.assertNotIn(b'http://',b)
        self.assertNotIn("private",wire.public_error(ValueError("private values")))
        with self.assertRaisesRegex(ValueError,'remote failure'):
            wire.fetch(io.BytesIO(b'{"halt":"private text"}\n'))
        with self.assertRaises(ValueError):cold.payload("db",[],tracking="bad")

    def test_timing_and_health(self):
        r=row(0)
        d=dict(end_ms=r['ms'],start_ms=r['ms']-2,last_clock_gaps=[],last_decision=[T,'quiet'],
               ticks_spot=dict(state='ok'),ticks_perp=dict(state='ok'),latest_card=r["cards"][0][:2])
        def call(cards,**kw):watch.timely(d,cards,kw.get("holes",[]),kw.get("issues",[]),T-50000)
        call(r['cards'])
        for alarms in [dict(holes=[T]),dict(issues=[T])]:
            with self.assertRaises(ValueError):call(r['cards'],**alarms)
        for v in [14999,17001]:
            bad=row(0)['cards']
            bad[1][1]=bad[1][0]+v
            with self.assertRaises(ValueError):call(bad)
        for key,value in [('last_clock_gaps',[T]),('last_decision',[T,'gap']),
                          ('ticks_spot',dict(state='full'))]:
            with patch.dict(d,{key:value}),self.assertRaises(ValueError):call(r['cards'])
        with self.assertRaises(ValueError):call(r['cards'][::2])

    def test_full_transition_exactly_once(self):
        transient=dict(archive=dict(state='full'))
        valid=dict(archive=dict(state='full',cap=8*wire.GIB))
        with patch.object(watch.time,"sleep") as nap:
            with patch.object(watch,"inspect",side_effect=[transient,valid]):
                self.assertEqual(watch.bounded_status(),valid)
            nap.assert_called_once_with(5.2)
            with patch.object(watch,"inspect",return_value=transient) as probe,self.assertRaises(ValueError):
                watch.bounded_status()
            self.assertEqual(probe.call_count,2)
            with patch.object(watch,"inspect",return_value=dict(archive=dict(state="ok"))) as probe,self.assertRaises(ValueError):
                watch.bounded_status()
            self.assertEqual(probe.call_count,1)

    def test_incomplete_or_wrong_process(self):
        trial.validate_window(self.rows,B,full=True)
        for v in [self.rows[:8],self.rows[:12]+self.rows[15:],list(reversed(self.rows))]:
            with self.assertRaises(ValueError):trial.validate_window(v,B,full=True)
        for k,x in [('valid',0),('binding','0'*64),('backlog',[1011,0])]:
            with patch.dict(self.rows[3],{k:x}),self.assertRaises(ValueError):
                trial.validate_window(self.rows,B,full=True)

    def test_single_retry_expired_baseline_and_stage_separation(self):
        with patch.object(trial,'watch',return_value=self.rows):
            key=trial.run(self.store,'before')['receipt']
        with patch.object(db,'database_run',side_effect=ValueError('stop')) as op:
            for retry in [False,False,True,True]:
                with self.assertRaises(ValueError):trial.run(self.store,'db',key,retry=retry)
            self.assertEqual(op.call_count,1)
            with patch.object(cold,'raw') as raw,self.assertRaises(ValueError):
                trial.run(self.store,'raw',key)
            raw.assert_not_called()
            with patch.object(cold,'timestamp',return_value=self.rows[-1]['ms']+5*3600000),self.assertRaisesRegex(ValueError,"expired"):
                trial.run(self.store,"raw",key)
        with patch.object(cold,"raw",side_effect=AssertionError),self.store.lock("daily"),self.assertRaises(BlockingIOError):
            trial.run(self.store,"raw",key)

    def test_transport_blocked_on_short_or_wrong_watch(self):
        for stop in [dict(done="wrong"),dict(halt="memory pressure")]:
            from contextlib import contextmanager
            @contextmanager
            def stream(*_):
                yield io.BytesIO(wire.encode(self.rows[-1])+b'\n'+wire.encode(stop)+b'\n')
            with patch.object(cold,'channel',stream),self.assertRaises(ValueError):
                trial.run(self.store,'before')

    def test_dynamic_reserve_throughout_transfer(self):
        import json
        d=json.loads((cold.ROOT/'docs/runbooks/phase5e_20261225/followup.json').read_text())['telemetry']
        d['archive']['bytes']=int(6.3*wire.GIB)
        d['sizes']['trades']=int(1.6*wire.GIB)
        d['free']=8*wire.GIB
        with self.assertRaisesRegex(ValueError,'snapshot reserve'):remote.safe_now(d)

    def test_unsettled_vs_reconciled(self):
        hole=(1,T+1,T+12,T+30)
        proof=dict(end=T+60000,state='jump_equal',skipped=1,expected=9,count=9,differences=['0.000']*5)
        args=([hole],T,T+70000)
        self.assertEqual(watch.reconcile(*args,[]),(1,0))
        self.assertEqual(watch.reconcile(*args,[proof]),(0,1))
        pair=[hole,(1,T+300,T+330,T+350)]
        self.assertEqual(watch.reconcile(pair,T+250,T+70000,[dict(proof,skipped=2)]),(0,2))
        for patch_ in [dict(count=8),dict(state='different'),dict(differences=['0.01']*5),dict(skipped=2)]:
            with self.assertRaises(ValueError):watch.reconcile(*args,[dict(proof,**patch_)])
        with self.assertRaises(ValueError):watch.reconcile([hole],T,T+165000,[])
        with self.assertRaises(ValueError):watch.reconcile([(2,*hole[1:])],T,T+8000,[])
