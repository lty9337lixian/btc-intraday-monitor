"""Only the optional BTC continuation unit's closed files. No trading configuration."""
if __package__:
    from .wire import *
    from .remote import Guard,LIVE,PIN,millis

EXTRA=Path("/var/lib/private/btc-depth-continuation")
PAIR=re.compile(r"([0-9]{13}-[a-f0-9]{32}-[0-9]{6})\.(seal\.json|ndjson\.gz)")


def extra_data(p,limit):
    s=exact(p)
    ensure(0<s.st_size<=limit and s.st_uid==p.parent.stat().st_uid,"bad continuation file")
    fd=os.open(p,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    with os.fdopen(fd,"rb") as f:
        ensure(os.path.samestat(os.fstat(fd),s),"changed continuation file")
        data=f.read(limit+1)
    ensure(s.st_size==len(data),"torn continuation")
    return data


def send_extra(stream,folder,skip,guard):
    ensure(folder.resolve(strict=True)==folder and folder.is_dir()
           and folder.stat().st_mode&0o077==0,"continuation root")
    # One sorted snapshot. A concurrent close can advance next day's inventory.
    inventory=sorted(p.name for p in folder.iterdir() if PAIR.fullmatch(p.name))
    ensure(len(inventory)<=50000,"too many entries")
    orphan={k for k in inventory if k.endswith(".gz")}
    names=[k for k in inventory if k.endswith(".seal.json")
           and not os.path.lexists(folder/(k[:-5]+".pending"))]
    info=dict(kind="continuation",release=PIN,at=millis(),names=names)
    head(stream,info)
    rows=[]
    for name in names:
        guard.poll()
        receipt=extra_data(folder/name,4096)
        item=json.loads(receipt)
        data_name=name[:-len(".seal.json")]+".ndjson.gz"
        ensure(item["name"]==data_name and data_name in orphan and encode(item)==receipt
               and HEX.fullmatch(item["sha256"]) and type(item["length"]) is int and
               0<item["length"]<=16*MIB,"receipt mismatch")
        orphan.remove(data_name)
        row=[name,digest(receipt),len(receipt),data_name,item["sha256"],item["length"]]
        src=exact(folder/data_name)
        ensure(src.st_uid==folder.stat().st_uid and src.st_size==row[5],"changed continuation file")
        head(stream,dict(row=row))
        guard.send(stream,receipt)
        if row[4] not in skip:
            data=extra_data(folder/data_name,16*MIB)
            ensure(len(data)==row[5] and digest(data)==row[4],"unsealed or corrupted")
            guard.send(stream,data)
        rows.append(row)
    guard.poll(force=True)
    head(stream,dict(done=digest(encode(rows)),unregistered=sorted(orphan)))


def continuation_main(skip):
    guard=Guard()
    if not os.path.lexists(EXTRA):
        head(sys.stdout.buffer,dict(absent=True))
        return
    send_extra(sys.stdout.buffer,EXTRA,set(skip),guard)
