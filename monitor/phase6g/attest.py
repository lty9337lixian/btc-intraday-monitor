"""Offline checker for separately authorized readbacks. No remote client or write."""
from hashlib import sha256
import re
from .base import encoded, ensure
from .minute import VERSION, REPEAT_VERSION, M


def unverified(local):
    return dict(expected=len(local["timing"]),documented=0,timely=0,certified=0,state="no_external_evidence")


def validate_slot(slot):
    t,n,err = slot["t"],slot["seq"],slot["all_clock_bound_ms"]
    ensure(all(type(x) is int for x in (t,n,err,slot["finish_ms"]))
           and 10**12<=t<10**13 and t%M==0 and 1<=n<=3
           and 0<err<=5000 and 15000<=slot["finish_ms"]<M-err
           and type(slot["digest"]) is str and re.fullmatch("[0-9a-f]{64}",slot["digest"]),
           "invalid local timing or digest")


def verify_one(slot,item,version=VERSION):
    validate_slot(slot)
    # The caller must first obtain the metadata and content from the authorized provider.
    fields = {"seq","minute","version","sha256","file_sha256","size","created","modified",
              "observed","owner_only","private_root","readback_sha256","unique_object"}
    ensure(type(item) is dict and set(item)==fields,"unexpected metadata shape")
    t,n = slot["t"],slot["seq"]
    obj = dict(version=version,seq=n,minute=t,sha256=slot["digest"])
    raw = encoded(obj)
    digest = sha256(raw).hexdigest()
    ensure(all(type(item[k]) is int and item[k]>0 for k in
               ("seq","minute","size","created","modified","observed")),"metadata time")
    ensure(all(item[k]==v for k,v in obj.items())
           and item["size"]==len(raw) and item["file_sha256"]==digest
           and item["readback_sha256"]==digest, "file or content mismatch")
    ensure(item["owner_only"] is True and item["private_root"] is True
           and type(item["unique_object"]) is str and re.fullmatch("[0-9a-f]{64}",item["unique_object"]),
           "private origin or identity not checked")
    created,observed = item["created"],item["observed"]
    err = slot["all_clock_bound_ms"]
    lower = slot["synced_ms"] if version==REPEAT_VERSION else slot["finish_ms"]
    ensure(type(lower) is int and slot["finish_ms"]<=lower<M-err,"invalid receipt time")
    ensure(created==item["modified"] and created>=t+lower-err
           and created<=observed+err and observed>=t+lower, "impossible write or readback")
    return created+err<t+M and observed+err<t+M


def assess(local,replies,*,simulation=True):
    ensure(type(simulation) is bool,"explicit boolean mode")
    if not simulation:
        from .minute import readback, FOLDER, REPEAT
        source = REPEAT if local["version"]==REPEAT_VERSION else FOLDER
        ensure(encoded(local)==encoded(readback(source)),"fresh full local replay required")
    ensure(local["version"] in (VERSION,REPEAT_VERSION) and len(local["timing"])==3 and local["certified"]==0,
           "wrong trial")
    for slot in local["timing"]:
        validate_slot(slot)
    if not replies:
        return unverified(local)
    ensure(len(replies)==3,"incomplete readback set")
    seen = set()
    prev = last_seen = 0
    times = []
    for i,(slot,item) in enumerate(zip(local["timing"],replies,strict=True),1):
        ensure(slot["seq"]==i and slot["t"]==local["timing"][0]["t"]+(i-1)*M,"wrong slot chain")
        ok = verify_one(slot,item,local["version"])
        ensure(item["unique_object"] not in seen and item["created"]>prev
               and item["observed"]>last_seen, "reused receipt or reversed clock")
        prev,last_seen = item["created"],item["observed"]
        seen.add(item["unique_object"])
        times.append(dict(seq=i,write_ms=prev-slot["t"],read_ms=last_seen-slot["t"],timely=ok))
    return dict(expected=3,documented=0 if simulation else 3,
                timely=0 if simulation else sum(x["timely"] for x in times),
                certified=0,state="simulation" if simulation else "operator_supplied_metadata",
                timing=times)
