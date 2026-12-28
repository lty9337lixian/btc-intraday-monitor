"""Small deterministic ridge logistic model; all transformations fitted on training data."""
from math import cos,sin,tau,log1p,exp,isfinite,fsum,sqrt
from decimal import Decimal as D
from .base import ensure, DAY

NAMES=["sin_utc","cos_utc","log_range","log_gross","log_n",
       "at10","at20","at30","at40","at50","edge_seconds","abs_flow_share"]


def features(r):
    ms=int(r["ms"])
    pos=(ms%60000)//1000
    delay=int(r["delay"])
    n=int(r["n"])
    gross,net=D(r["gross"]),D(r["net"])
    hist=D(r["history_bp"])
    ensure(ms%10000==0 and 0<=delay<=1000 and n>0 and gross>=100000 and 0<abs(net)<=gross
           and hist>=0 and abs(abs(net)/gross-D(r["imbalance"]))<=D("1e-26"),"bad features")
    clock=tau*(ms%DAY)/DAY
    return [sin(clock),cos(clock),log1p(float(hist)),log1p(float(gross)),log1p(n),
            *(float(pos==i) for i in range(10,60,10)),delay/1000,float(r["imbalance"])]


def quantile(values):
    ensure(len(values)>0 and all(isfinite(v) for v in values),"not a finite distribution")
    return sorted(values)[(3*len(values)+3)//4-1]


def dot(a,b):
    return fsum(u*v for u,v in zip(a,b,strict=True))


def probability(value):
    t=exp(-abs(value))
    return (1/(1+t)) if value>=0 else (t/(1+t))


def normalize(raw,center,sd):
    return [1.0]+[(x-c)/s if s else 0.0 for x,c,s in zip(raw,center,sd,strict=True)]


def solve(matrix,v):
    n=len(v)
    a=[row[:]+[rhs] for row,rhs in zip(matrix,v,strict=True)]
    for j in range(n):
        best=max(range(j,n),key=lambda i:abs(a[i][j]))
        a[j],a[best]=a[best],a[j]
        pivot=a[j][j]
        ensure(abs(pivot)>1e-13,"singular information matrix")
        a[j]=[x/pivot for x in a[j]]
        for i in range(n):
            if i!=j:
                weight=a[i][j]
                a[i]=[x-weight*y for x,y in zip(a[i],a[j],strict=True)]
    return [row[-1] for row in a]


def loss(design,labels,beta):
    z=[dot(x,beta) for x in design]
    return fsum(max(v,0)-y*v+log1p(exp(-abs(v))) for v,y in zip(z,labels,strict=True))+dot(beta[1:],beta[1:])/2


def fit(rows,labels):
    ensure(rows and len(rows)==len(labels) and all(type(y) is int for y in labels)
           and set(labels)=={0,1},"need both calibration classes")
    cols=list(zip(*rows,strict=True))
    ensure(cols and all(isfinite(v) for col in cols for v in col),"nonfinite design")
    center=[fsum(col)/len(rows) for col in cols]
    sd=[sqrt(fsum((v-c)**2 for v in col)/len(rows)) if max(col)!=min(col) else 0.0
        for col,c in zip(cols,center)]
    design=[normalize(x,center,sd) for x in rows]
    X=list(zip(*design))
    beta=[0.0]*len(X)
    for step in range(60):
        p=[probability(dot(x,beta)) for x in design]
        error=[a-y for a,y in zip(p,labels)]
        grad=[dot(col,error)+(beta[i] if i else 0.0) for i,col in enumerate(X)]
        norm=max(abs(x) for x in grad)
        if norm<1e-8:
            return dict(center=center,sd=sd,beta=beta,iterations=step,max_gradient=norm,
                        threshold=quantile(p))
        w=[v*(1-v) for v in p]
        matrix=[[fsum(u*v*a for u,v,a in zip(w,x,y))+float(i==j and i>0)
                 for j,y in enumerate(X)] for i,x in enumerate(X)]
        direction=solve(matrix,grad)
        old=loss(design,labels,beta)
        scale=1.0
        for _ in range(30):
            trial=[a-scale*b for a,b in zip(beta,direction)]
            if loss(design,labels,trial)<=old+1e-12:
                beta=trial
                break
            scale*=0.5
        else:
            raise ValueError("line search failed")
    raise ValueError("no convergence")


def predict(model,row):
    x=normalize(row,model["center"],model["sd"])
    p=probability(dot(x,model["beta"]))
    ensure(isfinite(p),"invalid score")
    return p,int(p>model["threshold"])
