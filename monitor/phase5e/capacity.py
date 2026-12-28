"""Isolated stage 5E-5 overlay. No rotation, deletion, backfill or change to quotas."""
from .build import replace


def amend(out):
    def patch(key,old,new):
        k="monitor/"+key
        out[k]=replace(out[k].decode(),old,new).encode()
    patch("quality.py","def next_check(end, now, valid):",'''def quota_pause(status, market, now):
    """Only suppress extra verification retries. Never synthesize a valid check or change its evidence."""
    run=status.get("run") or {}
    lane=status.get("ticks_"+market) or {}
    if not isinstance(run,dict) or not isinstance(lane,dict):
        return False
    start,at=run.get("start"),lane.get("at")
    return (run.get("state")=="active" and lane.get("state") in ("reserve","full")
            and type(start) is int and type(at) is int and type(now) is int
            and 0<start<=at<=now and now-at<=75000)


def next_check(end, now, valid):''')
    patch("quality.py","            await asyncio.sleep(next_check(end,now_ms(),valid))",
          '''            now=now_ms()
            paused=not valid and quota_pause(db.status(),market,now)
            await asyncio.sleep(next_check(end,now,valid or paused))''')
    patch("capture.py","                self.review.raw_bytes=n",
          '''                self.review.raw_bytes=n
                self.db.put_status("review_health",self.review.health())''')
    from .build import project_source
    out["monitor/capacity_status.py"]=project_source("capacity_status.py")
    patch("review_store.py","        self.fault = None\n        self.trusted_at = None",
          "        self.fault = None\n        self.last_card = None\n        self.trusted_at = None")
    patch("review_store.py","    def _send(self, task):",
          '''    def health(self):
        from .capacity_status import review_health
        return review_health(self)

    def _send(self, task):''')
    patch("review_store.py","            visible = self.clock()\n            if visible >= generated:",
          '''            self.last_visible = None
            visible = self.clock()
            if visible >= generated:''')
    patch("review_store.py",'                    self.c.execute("UPDATE cards SET visible=?',
          '                    changed=self.c.execute("UPDATE cards SET visible=?')
    patch("review_store.py","                                   (visible,VERSION,end))",
          '''                                   (visible,VERSION,end))
                if changed.rowcount==1:
                    self.last_visible=(end,visible)''')
    patch("review_store.py","                        store.freeze(*args)",
          '''                        if store.freeze(*args):
                            self.last_card=store.last_visible''')
    patch("dashboard.py","def snapshot(db,now):",
          "def snapshot(db,now):\n    from .capacity_status import warnings")
    patch("dashboard.py",'            "archive":statuses.get("archive"),',
          '''            "review_health":statuses.get("review_health"),
            "recording_warnings":warnings(statuses,now),
            "archive":statuses.get("archive"),''')
    patch("static/index.html",
          """ const good=active&&b?.i10!=null&&d.primed&&d.archive?.state==='ok';
 set('state',!d.now?'连接中断':!d.running?'采集已停止':!d.clock?'待校时':good?'行情正常':'部分数据待恢复');$('state').className=good?'ready':'';""",
          """ const liveBook=active&&b?.i10!=null&&d.primed;
 const warnings=[...(d.recording_warnings??['采集状态待检查'])];
 if(!liveBook)warnings.unshift('部分行情待恢复');
 const good=liveBook&&!warnings.length;
 const statusText=!d.now?'连接中断':!d.running?'采集已停止':!d.clock?'待校时':good?'行情正常':(liveBook?'行情更新中 · ':'')+warnings.join(' · ');
 set('state',statusText);$('state').className=good?'ready':'';""")
