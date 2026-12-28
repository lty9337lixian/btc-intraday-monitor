import asyncio
from collections import Counter
from copy import deepcopy
import csv
from decimal import Decimal as D
from html.parser import HTMLParser
import unittest
from unittest.mock import patch
from monitor.phase6i import slots,base as b,cases,recap,graphics,context,alignment
from monitor.phase6f.market import Bar

M=b.M


def row(t,flag="1"):
    return {"ms":str(t),"day":str(t//b.DAY),"marked_a":flag}


class Schedule(unittest.TestCase):
    def test_across_utc_boundaries(self):
        rows=[row(b.DAY+i*M) for i in [-50,9,10,70,130,195]]
        picked=slots.choose(rows)
        self.assertEqual([r["reason"] for r in picked],
                         ["show","cooldown","show","show","show","full"])
        self.assertEqual([r["position"] for r in picked],[1,None,1,2,3,None])

    def test_no_result_or_second_score_input(self):
        rows=[row(1),row(2,"0"),row(3),row(60*M+1)]
        changed=[dict(r,marked_b="1",p_b="-9",high="1",flow=0) for r in rows]
        self.assertEqual(slots.choose(rows),slots.choose(changed))
        self.assertEqual([r["reason"] for r in slots.choose(rows)],["show","unmarked","cooldown","show"])

    def test_bad_clock_or_unknown(self):
        for rows in ([row(1),row(1)],[row(2),row(1)],[row(1,"")]):
            self.assertRaises(ValueError,slots.choose,rows)

    def test_frozen_branch(self):
        with patch.object(slots,"strict_json",return_value={"decision":"go","checks":{"pass":True}}):
            self.assertRaisesRegex(ValueError,"A-only",slots.gate)

    def test_already_locked(self):
        with patch.object(context.src,"download") as fetch:
            self.assertRaisesRegex(ValueError,"already locked",asyncio.run,context.acquire())
            fetch.assert_not_called()

    def test_wrong_archive(self):
        self.assertRaises(ValueError,context.release,b.DAYS[0],"oi")
        self.assertRaises(ValueError,context.release,b.DAYS[-1],"perp")
        self.assertRaises(ValueError,context.decode,b.DAYS[-1],"oi",b"no",b"broken")


class ContextEdges(unittest.TestCase):
    def test_strict_prior_and_age(self):
        t=5*M
        frames={t-35000:(1,2),t:(2,3),t+30000:(8,9),t+60000:(10,11)}
        chosen=cases.orderbook(t,frames,sorted(frames))
        self.assertEqual([r["bid"] for r in chosen],[1,2,8])
        self.assertEqual([r["at"]-r["stamp"] for r in chosen],[35000,30000,30000])
        self.assertEqual(cases.orderbook(t+1,{t-35000:(1,2)},[t-35000])[0]["reason"],"unavailable")

    def test_invalid_not_replaced_or_duplicated(self):
        t=5*M
        frames={t-1000:(1,2),t+20000:(1,4),t+21000:None}
        r=cases.orderbook(t,frames,sorted(frames))
        self.assertEqual([x["reason"] for x in r],["ok","invalid","unavailable"])
        frames={t-1000:(1,3)}
        r=cases.orderbook(t,frames,sorted(frames))
        self.assertEqual([x["reason"] for x in r],["ok","no_new_frame","unavailable"])
        self.assertIsNone(r[1]["bid"])
        self.assertIn("无新快照",recap.depth_rows(r,t,t+M))
        self.assertIn("缺时间",recap.depth_rows(cases.orderbook(t,{},[]),t,t+M))

    def test_closed_minute_and_interest(self):
        t=21*M
        bar=Bar(D(1),D(2),D(0))
        future=Bar(D(5),D(8),D(99))
        src=dict(oi={5*M:D(4),20*M:D(4),25*M:D(9)},spot={t:bar,t+M:future},perp={t:bar},depth={})
        x=cases.context_at(t+59999,src,[])
        self.assertEqual(x["oi_delta"],0)
        self.assertEqual(x["minute_end"],t)
        self.assertEqual(x["spot"]["flow"],0)
        self.assertIn("净额为零",recap.comparison(x))
        src["spot"][t]=None
        del src["oi"][5*M]
        y=cases.context_at(t,src,[])
        self.assertIsNone(y["oi_delta"])
        self.assertIsNone(y["spot"])
        self.assertIn("资料不足",recap.comparison(y))
        self.assertEqual(recap.fmt(None),"缺数据")
        self.assertEqual(recap.fmt(0),"0.00")

    def test_frame_at_start_is_already_in_result(self):
        t=600000
        s=t+40000
        at=t+60000
        def classify(key):
            return alignment.phase(dict(reason="ok",stamp=key,at=at),t,s)
        self.assertEqual(classify(s-1),"between")
        self.assertEqual(classify(s),"result")
        self.assertEqual(classify(s+1),"result")
        self.assertRaises(ValueError,classify,at)
        self.assertRaises(ValueError,classify,at-35001)
        self.assertEqual(alignment.phase(dict(reason="ok",stamp=t,at=t+30000),t,s),"between")
        self.assertEqual(alignment.phase(dict(reason="invalid",stamp=t,at=t+30000),t,s),"unknown")

    def test_china_clock(self):
        self.assertEqual(cases.clock(0),"08:00:00")
        self.assertEqual(recap.interval(16*60*M-M,16*60*M),"01/01 23:59 – 01/02 00:00")


class Markup(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tags=Counter()
        self.attrs=[]

    def handle_starttag(self,tag,attrs):
        self.tags[tag]+=1
        self.attrs.append((tag,dict(attrs)))


class RealBook(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data,cls.stats=cases.run()
        cls.rows=cls.data["cases"]
        cls.page=recap.render(cls.data,cls.stats)

    def test_distribution(self):
        with (b.DATA/"display_slots.csv").open(newline="") as f:
            rows=list(csv.DictReader(f))
        self.assertEqual(Counter(r["reason"] for r in rows),
                         dict(show=15,cooldown=17,unmarked=727,full=186))
        self.assertEqual([int(r["ms"]) for r in rows if r["reason"]=="show"],[r["t"] for r in self.rows])
        self.assertTrue(all(y["t"]-x["t"]>=60*M for x,y in zip(self.rows,self.rows[1:])))
        self.assertEqual([sum(x["high"] for x in self.rows if x["utc"]==str(d)) for d in b.DAYS[3:]],[1,2,2,0,1])
        self.assertTrue(all(int(cases.clock(x["t"],"%H"))<12 for x in self.rows[:12]))
        self.assertEqual(self.stats,dict(displayed=15,evaluable=15,high=6,jump=10,outside=1,pairs=15,oi=15,valid_frames=45))

    def test_intervals(self):
        for x in self.rows:
            self.assertTrue(x["minute_end"]<=x["t"]<x["minute_end"]+M)
            self.assertTrue(x["oi_end"]<=x["t"]<x["oi_end"]+5*M)
            self.assertEqual(x["oi_end"]-x["oi_start"],15*M)
            self.assertEqual(D(x["oi_now"])-D(x["oi_before"]),D(x["oi_delta"]))
            self.assertEqual(x["right"]-x["t"],2000+int(x["flow"]["delay"]))
            self.assertTrue(30000<=x["start"]-x["right"]<90000)
            self.assertTrue(x["start"]%M==0 and x["end"]==x["start"]+5*M)
            self.assertEqual(len({y["stamp"] for y in x["depth"]}),3)
            self.assertTrue(all(0<y["at"]-y["stamp"]<=35000 for y in x["depth"]))
            self.assertEqual(len(x["past"]),5)
            self.assertEqual(len(x["future"]),5)
            self.assertEqual(x["high"],D(x["range_bp"])>D(self.data["threshold"]))

    def test_empty_or_partial_path(self):
        r=deepcopy(self.rows[0])
        r.update(high=None,range_bp=None)
        r["future"][1]=None
        text=recap.article(r)
        self.assertIn("结果未知",text)
        self.assertIn(">缺</text>",text)
        self.assertNotIn("None",text)
        r["future"]=r["past"]=[None]*5
        self.assertIn("缺失",graphics.candle_plot(r))

    def test_oi_series_and_after_start(self):
        report=alignment.audit(self.data)
        self.assertEqual(report["periods_compared"],1440)
        self.assertFalse(report["oi_arrival_verified"])
        self.assertTrue(report["context_only"])
        self.assertEqual(report["ends_compared"],30)
        self.assertEqual(report["minus_five_equal"],0)
        self.assertEqual(report["plus_five_equal"],0)
        self.assertEqual(report["frame_phase"],dict(before_t=15,between=21,result=9))
        detail=b.strict_json((b.DATA/"timing.json").read_bytes())
        self.assertFalse(detail["used_for_selection"])
        for r in detail["cases"]:
            for attr in ("oi_received_at","oi_sampled_at","oi_published_at"):
                self.assertIsNone(r[attr])
        text=self.page.decode()
        self.assertEqual(text.count('class="ph-result">已进入结果期'),9)
        self.assertEqual(text.count("实际采样、发布和本机到达时刻未知"),15)
        self.assertEqual(text.count("不能证明逐笔无损"),10)
        self.assertEqual(text.count("<circle "),45)

    def test_reject_wrong_oi_clock_or_period(self):
        for k,v in [("oi_now","-1"),("oi_end",self.rows[0]["oi_end"]+5*M)]:
            data=deepcopy(self.data)
            data["cases"][0][k]=v
            self.assertRaises(ValueError,alignment.audit,data)
        with patch.object(alignment,"PERIODS","f"*64):
            self.assertRaises(ValueError,alignment.check_periods)

    def test_offline_document(self):
        markup=Markup()
        markup.feed(self.page.decode())
        markup.close()
        self.assertEqual([markup.tags[t] for t in ("input","label","details","summary","svg","table")],
                         [5,5,15,15,30,30])
        self.assertFalse(set(markup.tags)&{"iframe","script","object","img","link","embed","form"})
        ids=[a["id"] for tag,a in markup.attrs if "id" in a]
        self.assertEqual(len(set(ids)),len(ids))
        self.assertEqual(len(ids),10)
        self.assertEqual(sum("open" in a for t,a in markup.attrs if t=="details"),5)
        for tag,a in markup.attrs:
            self.assertFalse(any(k.startswith("on") for k in a))
            for k in ("for","aria-controls"):
                if k in a:
                    self.assertIn(a[k],ids)
            if "href" in a:
                self.assertNotIn(":",a["href"])
                self.assertFalse(a["href"].startswith("/"))
        self.assertIn("展示偏早",self.page.decode())
        self.assertIn("未超过",self.page.decode())
        self.assertIn("日内时刻余弦值",self.page.decode())
