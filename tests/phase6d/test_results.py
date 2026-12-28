"""Integration guarantees for the offline, append-only outputs."""
import csv
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase,skipUnless
from unittest.mock import patch
from monitor.phase6d import publish as p
from monitor.phase6d.results import pc,signed,overview,history_report
from monitor.phase6d.input import DATA,DOC
from monitor.phase6d.daily import date6,M


class OutputTests(TestCase):
    def test_no_creation_by_default_and_no_clobber(self):
        with TemporaryDirectory() as tmp,patch.object(p,'DATA',Path(tmp).resolve()):
            a,b=p.DATA/'a',p.DATA/'b'
            with self.assertRaises(ValueError):p.compare_or_create({a:b'new'})
            self.assertFalse(a.exists())
            p.compare_or_create({b:b'old'},True)
            before=b.stat()
            with self.assertRaises(ValueError):p.compare_or_create({a:b'new',b:b'diff'},True)
            self.assertEqual(b.read_bytes(),b'old')
            self.assertFalse(a.exists())
            p.compare_or_create({a:b'new',b:b'old'},True)
            p.compare_or_create({a:b'new',b:b'old'})
            self.assertEqual(before.st_mtime_ns,b.stat().st_mtime_ns)
            self.assertEqual(before.st_ino,b.stat().st_ino)
            z=p.DATA/'z'
            z.symlink_to(b)
            with self.assertRaises(ValueError):p.compare_or_create({z:b'old'},True)
            with self.assertRaises(ValueError):p.compare_or_create({p.DATA.parent/'unauthorized':b'x'},True)

    def test_empty_is_not_zero(self):
        self.assertEqual(pc(None),'—')
        self.assertEqual(signed(None),'—')
        self.assertEqual(pc(0),'0.00%')
        self.assertEqual(p.canonical({'b':False,'a':None}),b'{"a":null,"b":false}\n')
        with self.assertRaises(ValueError):p.canonical({'x':float('nan')})

    def test_command_line_defaults(self):
        with patch.object(p,'build',return_value={}),patch.object(p,'compare_or_create') as api:
            p.main([])
            api.assert_called_once_with({},record=False)
            api.reset_mock()
            p.main(['--record'])
            api.assert_called_once_with({},record=True)


@skipUnless((DATA/'history.json').exists(),'full local delivery not installed')
class LocalReportTests(TestCase):
    def test_local_delivery(self):
        exp=json.loads((DATA/'history.json').read_bytes())
        s,l=exp['archive'],exp['local']
        z=json.loads((DATA/'field_events.json').read_bytes())
        days=json.loads((DOC/'DAILY.json').read_bytes())['days']
        out=overview(days,z,s,l)
        self.assertEqual((DATA/'index.html').read_text(),out)
        self.assertNotIn('<script',out)
        self.assertNotIn('https://',out)
        self.assertEqual((DOC/'HISTORY.md').read_text(),history_report(s,l,z))
        self.assertFalse(s['keep'])
        self.assertEqual(s['summary']['bounds'],[-30/730]*2)
        self.assertEqual(l['summary']['bounds'],[1/11,3/11])
        self.assertEqual([s['summary'][k]['hits'] for k in ('flow','price')],[716,746])
        self.assertEqual([l['summary'][k]['hits'] for k in ('flow','price')],[23,21])
        raw=(DATA/'events.csv').read_text(encoding='utf-8-sig')
        csvrows=list(csv.reader(io.StringIO(raw)))
        self.assertEqual(len(csvrows),167)
        self.assertEqual(set(map(len,csvrows)),{23})
        self.assertEqual([v[0] for v in csvrows[1:]],[date6(x['end']-M,'%F %T') for x in z['events']])
        self.assertEqual(sum(d['shown'] for d in days),15839)
        self.assertEqual(sum(d['unknown'] for d in days),5)
        self.assertEqual(sum(d['events'] for d in days),166)
        self.assertEqual(sum(d['ready'] for d in days),15016)
        for r in [s,l]:
            for e in r['events']:
                self.assertEqual(e['rv'] is not None,'high' in e)
                self.assertTrue(e['rv'] is None or e['high']==(e['rv']>r['threshold']))
        actual={e['end']:e for e in z['events']}
        for e in l['events']:
            if e['rule']!='flow':continue
            b=actual[e['t']]['outcomes']['60']
            self.assertEqual(e.get('direction'),b.get('direction'))
            self.assertEqual(e['rv'],b.get('rv'))
