from html.parser import HTMLParser
import unittest
from monitor.phase6h.view import render,bar,pct,card


class Scan(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids=[]
        self.targets=[]
        self.checked=[]
        self.files=[]

    def handle_starttag(self,tag,attrs):
        a=dict(attrs)
        if tag in ("script","iframe","img") or "src" in a:
            raise ValueError("unexpected dependency")
        if "id" in a:
            self.ids.append(a["id"])
        if "for" in a:
            self.targets.append(a["for"])
        if "checked" in a:
            self.checked.append(a["id"])
        if "href" in a:
            self.files.append(a["href"])


class Dashboard(unittest.TestCase):
    def test_control_pairing_and_denominator(self):
        a=dict(n=10,along=3,against=2,still=5,moved=5,move_pct=50,given_move_pct=60)
        b=dict(a,along=2,still=6,moved=4,move_pct=40,given_move_pct=50)
        v=dict(large=a,small=b)
        x=dict(v,by_day_side=[dict(v,day="2026-12-26",side="sell")],by_side=dict(buy=v,sell=v),
               move_strata=dict(n=1,positive=1),given_move_strata=dict(n=1,positive=1))
        text=render(dict(trades=x,books=x,delayed=x)).decode()
        p=Scan()
        p.feed(text)
        self.assertEqual(len(p.ids),len(set(p.ids)))
        self.assertEqual(p.checked,["trades"])
        self.assertEqual(p.targets,["trades","delayed","books"])
        self.assertTrue(all(f"#{name}:checked~#v-{name}" in text and name in p.ids
                            and "v-"+name in p.ids for name in p.targets))
        self.assertTrue(all("://" not in f for f in p.files))
        self.assertIn("3 / 5",text)
        self.assertIn("3 / 10",text)

    def test_undefined_and_invalid(self):
        self.assertEqual(pct(None),"未定义")
        self.assertIn("未定义",card("a",{"p":None},{"p":0},"p"))
        self.assertRaises(ValueError,bar,"sample",dict(n=3,along=2,against=5,still=0))
