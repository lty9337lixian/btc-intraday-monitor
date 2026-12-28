"""Extra offline acceptance for consecutive 5E archive generations.

Only pinned generations from a private, closed local vault are considered. This does not
change the existing take/restore programs. A passing check does not erase known gaps.
"""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import json

from ..offline_archive import require, database, DATABASES
from ..retention import manifest, assemble, verify_copy, writable, exclusive
from ..retention_check import extends

TABLES={
    "clock_probes_v1":("id INTEGER PRIMARY KEY,run INTEGER,wall INTEGER,rtt INTEGER,elapsed INTEGER,"
                       "offset INTEGER,state TEXT,error TEXT,held INTEGER,expires INTEGER"),
    "depth_unsealed_v1":"name TEXT PRIMARY KEY,length INTEGER,state TEXT"
}


def rows(db, table):
    columns=TABLES[table].split(",")
    got=db.execute("PRAGMA table_xinfo("+table+")").fetchall()
    spec=[(i,field.split()[0],field.split()[1],0,None,int(i==0),0)
          for i,field in enumerate(columns)]
    require(got==spec and db.execute(
        "SELECT type FROM sqlite_master WHERE name=?",(table,)).fetchone()==("table",),
        "missing or changed diagnostic table")
    previous=None
    for row in db.execute("SELECT * FROM "+table+" ORDER BY 1"):
        key=row[0]
        require((type(key) is int and key>0) if table=="clock_probes_v1" else
                (type(key) is str and bool(key)), "bad diagnostic key")
        require(previous is None or previous<key,"ambiguous history")
        if table=="clock_probes_v1":
            _,run,wall,rtt,elapsed,offset,state,error,held,expires=row
            require(all(type(n) is int for n in (run,wall,rtt,elapsed,held,expires))
                    and run>0 and wall>0 and elapsed>=0 and expires>=0
                    and state in ("good","unreachable","slow","invalid","skew","wall_step")
                    and (type(offset) is int or offset is None)
                    and (error is None or (type(error) is str and 0<len(error)<=128))
                    and held in (0,1) and (not held or state in ("slow","unreachable"))
                    and (state not in ("good","slow","skew") or type(offset) is int)
                    and (state!="unreachable" or error is not None)
                    and (state!="good" or (expires==wall+150000 and abs(offset)<=1000
                                          and 0<=rtt<=2000 and elapsed<=2000))
                    and (not held or wall<=expires<=wall+150000)
                    and (state=="good" or held or expires==0),"invalid clock probe")
        else:
            require(Path(key).name==key and key.endswith(".gz") and type(row[1]) is int
                    and row[1]>=0 and row[2]=="unverified_after_restart","invalid unsealed record")
        previous=key
        yield row


def diagnostics(old,new):
    out={}
    with closing(database(old)) as prior,closing(database(new)) as current:
        for table in TABLES:
            a,b=rows(prior,table),rows(current,table)
            r=next(b,None)
            kept=added=0
            for row in a:
                while r and r[0]<row[0]:
                    require(table!="clock_probes_v1","inserted historical probe")
                    added+=1
                    r=next(b,None)
                require(row==r,"diagnostic history lost or rewritten")
                kept+=1
                r=next(b,None)
            added+=int(r is not None)+sum(1 for _ in b)
            out[table]={"unchanged":kept,"added":added}
    return out


def verify_pair(vault,previous,current):
    root=writable(vault)
    with exclusive(root):
        return _verify_locked(root,previous,current)


def _verify_locked(root,previous,current):
    a,b=(manifest(root,k) for k in (previous,current))
    require(b["previous"]==previous and a["report"]["window"]["stop"]<=b["report"]["window"]["stop"],
            "not consecutive generations")
    with TemporaryDirectory() as folder:
        p=Path(folder).resolve()
        old,new=p/"prior",p/"current"
        for d,doc in ((old,a),(new,b)):
            d.mkdir(mode=0o700)
            assemble(root,d,doc)
            verify_copy(d,doc)
        for name in DATABASES:
            extends(old/name,new/name,name)
        return {"prior":previous,"current":current,
                "grades":[a["report"]["grade"],b["report"]["grade"]],
                "diagnostics":diagnostics(old/"record.sqlite",new/"record.sqlite")}


if __name__=="__main__":
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("vault",type=Path)
    parser.add_argument("prior")
    parser.add_argument("current")
    args=parser.parse_args()
    print(json.dumps(verify_pair(args.vault,args.prior,args.current),indent=2))
