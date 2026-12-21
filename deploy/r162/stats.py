"""Summarize four paired historical cases per successful lab start."""
import json, math, statistics, sys
from pathlib import Path

def q(a,p):
    return sorted(a)[math.ceil(len(a)*p)-1]
runs=[]
for path in sys.argv[1:]:
    data=[json.loads(line) for line in Path(path).read_text().splitlines()]
    if not data:
        raise ValueError('empty run')
    runs.append({(r['arm'],r['case'],r['phase']):r['ms'] for r in data if r.get('ok')})
for phase in ['cold','repeat']:
    def times(arm):
        return [run.get((arm,i,phase),math.inf) for run in runs for i in range(1,5)]
    a,b=times('A'),times('B')
    for arm,x in [('A',a),('B',b)]:
        ok=[t for t in x if math.isfinite(t)]
        print(phase,arm,len(ok),len(x),'cdf',*[sum(t<=limit for t in x) for limit in (200,500,1000,3000,10000)],'p50/95/99',*[q(x,p) for p in (.5,.95,.99)],'success',*[q(ok,p) if ok else '-' for p in (.5,.95)])
        print('cases',*[q(x[i::4],.5) for i in range(4)])
    diff=[y-x for x,y in zip(a,b) if math.isfinite(x+y)]
    print('paired',len(diff),'B faster',sum(t<0 for t in diff),'median B-A',statistics.median(diff) if diff else '-')
