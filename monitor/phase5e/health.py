"""Local watchdog. No installs, restarts, notifications to external services or file writes."""
from datetime import datetime, timezone, timedelta
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
from .probe import PIN, VERSION, RELEASE, millis

ROOT = Path(__file__).resolve().parents[2]
GIB = 1024**3
MIB = 1024**2
CST = timezone(timedelta(hours=8))


def number(x):
    if type(x) is not int or x<0 or x>=2**63:
        raise ValueError("bad metric")
    return x


def identity(d):
    if (d["version"]!=VERSION or d["release"]!=RELEASE or d["manifest"]!=PIN or
            d["same_process"] is not True or number(d["pid"])<2 or
            not 0<number(d["run"]["start"])<=number(d["end_ms"])):
        raise ValueError("untrusted identity")
    return (d["run"]["start"],d["pid"],number(d["restarts"]))


def evaluate(d, now, previous=None):
    """Caller supplies wall time independently. Any partial or invalid sample fails closed."""
    issues=[]
    def check(bad,code,critical=True):
        if bad:
            issues.append([2 if critical else 1,code])
    def age(stamp,threshold,code):
        check(not -1000 <= now-number(stamp) <= threshold,code)
    try:
        number(now)
        check(d["version"]!=VERSION or d["release"]!=RELEASE or d["manifest"]!=PIN or
              d["same_process"] is not True or number(d["pid"])<2, "采集器身份不符")
        begin,last=number(d["start_ms"]),number(d["end_ms"])
        age(begin,30000,"巡检快照过期")
        check(not 0<=last-begin<=9000 or last>now+1000,"巡检时间异常")
        run=d["run"]
        check(run["state"]!="active" or run["continuous"] is not True,"采集未运行")
        check(not 0<number(run["start"])<=last,"启动时刻异常")
        age(run["at"],15000,"采集心跳滞后")
        cur=identity(d)
        if previous is not None:
            prior=identity(previous)
            check(cur[:2]!=prior[:2],"进程发生变更，核对交接缺口",False)
            check(cur[2]>prior[2],"检测到自动重启")
            check(cur[2]<prior[2],"重启计数回退",False)
        clock=d["clock"]
        check(clock["state"]!="ok" or clock["start"]!=run["start"] or
              type(clock["offset"]) is not int or abs(clock["offset"])>1000 or
              number(clock["rtt"])>2000,"校时不可信")
        age(clock["at"],150000,"可信时间过期")
        check(number(clock["at"])<run["start"] or number(run["at"])<run["start"],"进程时间不一致")
        decision,kind=d["last_decision"]
        age(decision,330000,"五分钟判定停滞")
        check(decision%300000!=0 or decision+10000>last+1000 or
              kind not in {"opp","same","zero","unknown","quiet","gap","cooldown"},"判定记录非法")
        check(d["last_decision"][1]=="gap","最近判定缺失")
        age(d["latest_second"],6000,"盘口采样停滞")
        check(d["book"]["state"]!="ok","盘口重建中",False)
        age(d["book"]["at"],15000,"盘口心跳滞后")
        check(number(d["seconds_count"])!=60 or number(d["seconds_span"])!=59000 or
              number(d["valid_seconds"])!=60,"最近一分钟盘口存在无效秒",False)
        gaps=d["last_clock_gaps"]
        check(type(gaps) is not list or any(type(t) is not int or
              not d["latest_second"]-d["seconds_span"]<=t<=d["latest_second"] for t in gaps),
              "盘口缺口记录无效")
        check(number(d["valid_seconds"])==0 or bool(d["last_clock_gaps"]),
              "最近一分钟盘口失效或校时异常")
        end,vis=d["latest_card"]
        age(end,100000,"分钟卡停写")
        age(vis,100000,"分钟卡发布停滞")
        check(number(vis)<number(end)+15000,"分钟卡时间异常")
        for m,cn in (("spot","现货"),("perp","永续")):
            state=d["ticks_"+m]
            check(state["state"]!="ok",cn+"逐笔非正常")
            age(state["at"],30000,cn+"逐笔心跳过期")
            check(number(state["backlog"])>=10000,cn+"队列积压",False)
            check(number(state["cap"])!=4*GIB,cn+"逐笔容量配置变化")
            event,recv,ready=d["lanes"][m]
            for stamp,what in [(event,"成交"),(recv,"接收"),(ready,"提交")]:
                age(stamp,30000,cn+what+"滞后")
            check(number(ready)<number(recv) or number(recv)+1000<number(event),cn+"提交顺序异常")
        arc=d["archive"]
        check(arc["state"]!="ok","原始盘口已停录或状态异常")
        age(arc["at"],15000,"归档心跳滞后")
        check(number(arc["cap"])!=8*GIB,"原始盘口上限变化")
        raw=number(arc["bytes"])
        tape=number(d["sizes"]["trades"])
        review=number(d["sizes"]["review"])
        check(min(tape,review,number(d["sizes"]["record"]))==0,"数据库为空")
        free=number(d["free"])
        protected=6*GIB+max(0,8*GIB-raw)+max(0,4*GIB-tape)+264*MIB
        check(free<=6*GIB,"磁盘已低于停采保护线")
        check(free<=protected,"复核写入空间不足")
        check(free<=protected+GIB,"磁盘预留余量不足 1 GiB",False)
        # Stress budgets per day; do not extrapolate growth after a quota transition.
        for label,used,cap,daily in (("原始盘口",raw,8*GIB,640*MIB),
                                      ("逐笔",tape,4*GIB,180*MIB),
                                      ("分钟复核",review,GIB-8*MIB,40*MIB)):
            if used>=cap:
                check(True,label+"已接近或触及写入上限")
            elif cap-used<=daily*7:
                check(True,label+"按压力预算不足七天",cap-used<=daily)
    except (ValueError,KeyError,IndexError,TypeError,AttributeError,OverflowError):
        check(True,"缺少必需观测或字段无效")
    return {"level":max([a[0] for a in issues],default=0),
            "alerts":[x[1] for x in issues]}


def query():
    """Read status with the existing host pinning. Do not forward ports, agents or stderr."""
    cmd="""set -eu
source deploy/client.zsh
/usr/bin/ssh "${btc_opts[@]}" -o ClearAllForwardings=yes -o UpdateHostKeys=no -T "$target" 'test "$(id -un)" = admin && sudo -n /usr/bin/nice -n 15 /usr/bin/timeout 9 /usr/bin/python3 -I -B -'"""
    data=Path(__file__).with_name("probe.py").read_bytes()
    if hashlib.sha256(data).hexdigest()!="37fc46499af362a6b2cba1e7b98b1b0d649a8ab31f71abc1ce0c9ecc86160805":
        raise ValueError("unreviewed probe")
    x=subprocess.run(["/bin/zsh","-f","-c",cmd],cwd=ROOT,input=data,stdout=subprocess.PIPE,
                     stderr=subprocess.DEVNULL,check=True,timeout=25)
    if not 0<len(x.stdout)<16384:
        raise ValueError("no telemetry")
    return json.loads(x.stdout)


def check_once(previous=None):
    try:
        current=query()
        now=millis()
        result=evaluate(current,now,previous)
        solo=evaluate(current,now)
        if any(a in solo["alerts"] for a in ("缺少必需观测或字段无效","采集器身份不符",
                "启动时刻异常","巡检快照过期","巡检时间异常","进程时间不一致")):
            current=previous
    except (OSError,ValueError,subprocess.SubprocessError,TypeError):
        current=previous
        result={"level":2,"alerts":["未能取得可信状态，请核查采集器和连接"]}
    return current,result


def main():
    p=argparse.ArgumentParser(description="BTC 只读巡检，每次只输出本地结果。")
    p.add_argument("--watch",action="store_true",help="前台每三分钟检查，Control-C 停止")
    args=p.parse_args()
    previous=None
    while True:
        previous,r=check_once(previous)
        ts=datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S")
        if r["level"] and sys.stdout.isatty():
            print("\a",end="")
        print(ts,["正常","注意","告警"][r["level"]], " · ".join(r["alerts"]),flush=True)
        if not args.watch:
            return r["level"]
        time.sleep(180)


if __name__=="__main__":
    sys.exit(main())
