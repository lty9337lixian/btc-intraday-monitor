"""Isolated 5A-compatible decision write. 'written' is under-lock adjudication, not delivery."""
import copy
import sqlite3
from types import SimpleNamespace

from monitor.rules import GRACE,VERSION
from monitor.storage import encode
from monitor.feed import STEP,now_ms
from monitor.decision import resume


def begin(conn):
    if conn.in_transaction:
        raise RuntimeError("unexpected shared transaction")
    prior=conn.execute("PRAGMA busy_timeout").fetchone()[0]
    try:
        conn.execute("PRAGMA busy_timeout=0")
        try:conn.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode&255 in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED):
                return False
            raise
    finally:
        conn.execute(f"PRAGMA busy_timeout={prior}")
    return True


def recover_batch(owner,started):
    """Do not let the legacy DB.record commit one row at a time."""
    conn=owner.db.conn
    if not begin(conn):return None
    try:
        stamp=now_ms()
        if stamp<started or not owner.clock_healthy(stamp):return None
        def offline(version,t,result,until,segment,detail,alert):
            if alert or version!=VERSION or result!="gap" or detail.get("reason")!="offline":
                raise RuntimeError("unexpected startup event")
            conn.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)",
                         (version,t,result,until,segment,encode(detail)))
        view=SimpleNamespace(conn=conn,directory=owner.db.directory,record=offline)
        next_t,gate=resume(view,stamp,limit=16)
        ready=now_ms()
        if ready<stamp or not owner.clock_healthy(ready):return None
        conn.commit()
        owner.next_t,owner.gate=next_t,gate
        return ready
    finally:
        if conn.in_transaction:conn.rollback()


def attempt(owner,t,started,inputs):
    conn=owner.db.conn
    if not begin(conn):return None
    try:
        stamp=now_ms()
        cutoff=t+GRACE
        if not (cutoff<=started<=stamp and owner.clock_healthy(stamp)):
            return None
        gate=copy.copy(owner.gate)
        missed=stamp>cutoff+2000
        if missed:
            result=gate.unknown(t)
            detail=dict(reason="deadline_missed",cutoff=cutoff,written=stamp)
        else:
            if inputs is None:return None
            f,s,q,d=inputs
            result=gate.accept(t,f,s,q)
            detail=dict(d,written=stamp)
        conn.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)",
                     (VERSION,t,result,gate.until,gate.segment,encode(detail)))
        if result=="opp" and stamp<t+STEP:
            conn.execute("INSERT INTO outbox VALUES(?,?,?)",(VERSION,t,t+STEP))
        ready=now_ms()
        if ready<stamp or (not missed and ready>cutoff+2000) or not owner.clock_healthy(ready):
            return None
        conn.commit()
        owner.gate=gate
        owner.next_t=t+STEP
        return ready
    finally:
        if conn.in_transaction:conn.rollback()
