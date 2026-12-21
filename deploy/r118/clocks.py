"""Measure actual warm completion from receipt of the matched hint."""
from pathlib import Path
import json,sys,statistics,math
def audit(p):
    rows=list(map(json.loads,(p/'events.jsonl').open()))
    hints={(r['token'],r['meta']):r for r in rows if r['kind']=='hint'}
    pairs=[(e,hints[(e['token'],e['meta'])]) for e in rows if e['kind']=='chain' and (e['token'],e['meta']) in hints]
    times=[(round((e['t0']-h['at'])*1000,2),round((h['done']-h['at'])*1000,2),round((h['meta_ready']-h['at'])*1000,2)) for e,h in pairs if 'done' in h]
    print(p.name,'matched',len(pairs),'warm success',len(times),'early',sum(e['t0']>h['at'] for e,h in pairs))
    if not times:return
    for name,t in [('lead',[r[0] for r in times]),('download',[r[1] for r in times]),('meta',[r[2] for r in times]),('image',[r[1]-r[2] for r in times])]:
        print(name,'min med p95 max',*[round(v,2) for v in (min(t),statistics.median(t),sorted(t)[math.ceil(.95*len(t))-1],max(t))])
    print('lead by quarter',[round(statistics.median([r[0] for r in times[len(times)*i//4:len(times)*(i+1)//4]]),2) for i in range(4)] if len(times)>=4 else [])
    print('ready by ms from hint',{b:sum(r[1]<b for r in times) for b in (200,400,500,1000,3000,10000)})
    print('hosts',sorted({r.get('img_host') for r in rows if r.get('img_host') and r.get('ok')}))
for p in sys.argv[1:]:audit(Path(p))
