"""Offline replay and reproducibility check. No SSH, network, database, service or scheduled job."""
import argparse
import json
import os
import tempfile

from .daily import DATA,DOC,load,timeline,ensure,PROTOCOL
from .flow import analysis
from .flow_report import report,export
from .compare import historical,field
from .view import daypage
from .results import overview,history_report


def canonical(obj):
    return (json.dumps(obj,ensure_ascii=False,sort_keys=True,allow_nan=False,separators=(',',':'))+'\n').encode()


def build():
    rows,books,frames=load()
    days=timeline(rows,books)
    flow=analysis(rows,books)
    history=historical()
    local=field(rows,history['threshold'])
    ensure(len(days)==local['summary']['days'] and
           sum(d['events'] for d in days)==len(flow['events']) and
           sum(d['ready'] for d in days)==local['summary']['eligible'] and
           local['summary']['flow']['candidates']==len(flow['events']),"inconsistent frozen sample")
    brief={k:v for k,v in history.items() if k not in ('events','days')}
    brief['local_summary']=local['summary']
    return {DATA/'daily.html':daypage(days,rows).encode(),
            DATA/'index.html':overview(days,flow,history,local).encode(),
            DATA/'events.csv':export(flow['events']).encode('utf-8-sig'),
            DATA/'field_events.json':canonical(flow),
            DATA/'history.json':canonical(dict(archive=history,local=local)),
            DATA/'receipts.json':canonical(frames),
            DOC/'DAILY.json':canonical(dict(days=days,protocol=PROTOCOL)),
            DOC/'SUMMARY.json':canonical(brief),
            DOC/'FLOW.md':report(flow).encode(),
            DOC/'HISTORY.md':history_report(history,local,flow).encode()}


def compare_or_create(outputs,record=False):
    missing=[]
    for name,content in outputs.items():
        ensure(name.parent in (DATA,DOC) and name.resolve()==name and name.parent.is_dir(),
               'output location')
        if name.exists():
            ensure(name.is_file() and name.stat().st_size==len(content) and name.read_bytes()==content,
                   'existing output differs: '+name.name)
        else:
            ensure(record,'missing: '+name.name)
            missing.append(name)
    for name in missing:
        with tempfile.NamedTemporaryFile(dir=name.parent) as tmp:
            tmp.write(outputs[name])
            tmp.flush()
            os.fsync(tmp.fileno())
            os.link(tmp.name,name)
        ensure(name.read_bytes()==outputs[name],'output verification failed')


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    parser.add_argument('--record',action='store_true',help='create absent local reports only')
    args=parser.parse_args(argv)
    outputs=build()
    compare_or_create(outputs,record=args.record)
    print('6D offline replay OK · %s deterministic files'%len(outputs))


if __name__=='__main__':
    main()
