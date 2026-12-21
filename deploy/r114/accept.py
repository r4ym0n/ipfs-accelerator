"""Real WS events, strict 200 ms, failed or skipped events count as infinity."""
import json,math,statistics,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r111'))
from goal import window

def times(x,a):
    r=x.get(a,{})
    if not r.get('ok'):return math.inf
    return r['logo_end']

def stats(ts):
    good=sorted(t for t in ts if math.isfinite(t))
    def show(t):return round(t,2) if math.isfinite(t) else None
    def quant(v,p):return show(sorted(v)[math.ceil(len(v)*p)-1]) if v else None
    return dict(n=len(ts),ok=len(good),coverage=round(len(good)/len(ts),4) if ts else None,
        lt200=sum(t<200 for t in good),by_ms={k:sum(t<=k for t in good) for k in [500,1000,3000,10000]},
        p50=show(statistics.median(ts)) if ts else None,p95=quant(ts,.95),p99=quant(ts,.99),
        success50=show(statistics.median(good)) if good else None,success95=quant(good,.95),success99=quant(good,.99),
        passed=bool(ts and statistics.median(ts)<200))
def report(rows):
    pairs=[times(r,'race')-times(r,'base') for r in rows if all(math.isfinite(times(r,a)) for a in ('base','race'))]
    return dict(base=stats([times(r,'base') for r in rows]),race=stats([times(r,'race') for r in rows]),
        pairs=len(pairs),faster=sum(x<0 for x in pairs),delta50=round(statistics.median(pairs),2) if pairs else None)
def run(paths):
    rows=[]
    out={}
    for p in paths:
        group=window(p)
        out[p.name]=report(group)
        rows.extend(group)
    rows.sort(key=lambda r:r['event']['t0'])
    out['all']=report(rows)
    out['ipfs']=report([r for r in rows if r['event']['meta']])
    out['other']=report([r for r in rows if not r['event']['meta']])
    first={}
    for r in rows:
        im=r.get('race',{}).get('image') or r.get('base',{}).get('image')
        if im:first.setdefault(im,r)
    out['first_image']=report(list(first.values()))
    return out
if __name__=='__main__':print(json.dumps(run(list(map(Path,sys.argv[1:]))),indent=2))
