import io,unittest,zlib
from monitor.phase6d.input import *
from monitor.phase5f.wire import head

T=window6(25)[0]+M
P=[4,'99.2','103','200','150','100','verified']
S=[None]*6+['unknown']
R=[T,T+15008,'buy','90',1440,P,S,[None,[T,T+10,T+20,'123.4'],None]]
N=T+2*DAY6

def frame(rows,**options):
    stream=io.BytesIO()
    data=zlib.compress(encode(rows))
    head(stream,dict(size=len(data),sha=digest(data),begin=N,day=25,rows=len(rows)))
    stream.write(data)
    tail=dict(end=N+100,sha=digest(data),checks=4,day=25,max_queue=0,valid=60,elapsed_ms=100)
    head(stream,dict(tail,**options))
    return stream.getvalue()


class InputTests(unittest.TestCase):
    def test_sources(self):
        from monitor.phase6d.extract import project6, VER6
        def check(tick,stamp=T+15002):
            c=dict(version=VER6,symbol="BTCUSDT",end=T,result="normal",threshold="100",history=1440,
                   generated=stamp,cutoff=T+15000,markets=dict(perp=tick,spot={"grade":"unknown"}))
            project6(T,T+29000,"normal",c)
        x=dict(origin="binance_1m",exchange_ms=T-1,received=T+100,ready=T+150,grade="aggregate")
        check(x)
        proof=dict(state="matched",end=T,count=4,expected=4,skipped=0,differences=["0"]*5,
                   left=30,right=35,digest="f"*64,max_ready=T+10,received_by=T+100)
        f=dict(x,count=4,grade="verified",checked=T+200,check=proof)
        check(f)
        for delta in ({"left":None,"right":5},{"left":0,"right":5},{"left":True,"right":6}):
            with self.assertRaises(ValueError):check(dict(f,check=dict(proof,**delta)))
        for field in ("left","right","digest"):
            with self.assertRaises(ValueError):check(dict(f,check={k:v for k,v in proof.items() if k!=field}))
        for change in (dict(origin="backfill"),dict(exchange_ms=T),dict(received=T-1),dict(ready=T+15001)):
            with self.assertRaises(ValueError):check(dict(x,**change))
        with self.assertRaises(ValueError):check(x,T+17001)

    def test_offline_only(self):
        from monitor.phase6d import input as frame_reader
        self.assertFalse(hasattr(frame_reader,'pull'))

    def test_safe(self):
        for day in (19,26,True,'25',0):
            with self.assertRaises(ValueError):window6(day)
        body=payload(25,'b'*64)
        self.assertIn(b'    protect()\n    export6(25,WATCH_BINDING)',body)
        for b in (b'.backup(',b'unlink(',b'UPDATE cards',b'rmtree('):self.assertNotIn(b,body)
        self.assertNotIn(b' __main__',body)

    def test_integrity(self):
        data=frame([R])
        self.assertEqual(receive6(io.BytesIO(data),25,N)[0],[R])
        for raw in (data[:-5],data+b'1',frame([R,R]),frame([R],valid=59),frame([R],max_queue=50),
                    frame([R],checks=2),frame([R],day=24)):
            with self.assertRaises(ValueError):receive6(io.BytesIO(raw),25,N)

    def test_semantics(self):
        for k,x in ((0,T+1),(1,T+14999),(2,'normal'),(3,'100'),(4,1),
                     (5,P[:5]+['90','aggregate']),(6,[0]+S[1:]),
                     (7,[None,[T,T,T+15001,'12'],None])):
            row=list(R)
            row[k]=x
            with self.assertRaises(ValueError):validate6(25,[row],N)
        good=[T,T+15001,'unknown',None,6,S,S]
        validate6(25,[good],N)
        for x in ('NaN','-2e94','Infinity',None,False):
            with self.assertRaises(ValueError):decimal(x)
