"""Pair by original trigger and require successful byte-checked reads."""
import sys,json,math,statistics,collections
from pathlib import Path
def dist(xs):
    return [round(statistics.median(xs),1),round(sorted(xs)[math.ceil(.95*len(xs))-1],1)] if xs else []
def analyse(path):
    rows=list(map(json.loads,(Path(path)/'events.jsonl').open()))
    a={x['token']:x for x in rows if x['kind']=='pair'}
    u={(x['token'],x['arm']):x for x in rows if x['kind']=='user'}
    h={x['token']:x for x in rows if x['kind']=='hint'}
    if '--partial' not in sys.argv:assert rows[-1]['kind']=='end' and len(a)==len(h)==rows[-1]['n']==len(u)//2
    pairs=[]
    for m,v in a.items():
        if not (m in h and (m,'base') in u and (m,'merged') in u):continue
        pairs.append((v,u[m,'merged' if v['warm']=='base' else 'base'],u[m,v['warm']],h[m]))
    print(path,len(a),len(pairs),rows[-1]['kind'],'peers',[x['peers'] for x in rows if x['kind']=='node'])
    for g in ['all','pump','ray_404','ray_ok','base','merged']:
        subset=[x for x in pairs if g in ('all',x[0]['group'],x[0]['warm'])]
        if not subset:continue
        print(g,len(subset),'warm receipt',sum(not y[3]['err'] for y in subset))
        for i in [1,2]:
            times=[x[i]['logo_end'] for x in subset if x[i]['ok']]
            print(i,[sum(t<=d for t in times) for d in [500,1000,3000,10000]],dist(times))
        both=[(l,r) for v,l,r,hint in subset if l['ok'] and r['ok']]
        ds=[r['logo_end']-l['logo_end'] for l,r in both]
        print('pairs/wins',len(ds),sum(d<0 for d in ds),dist(ds),'conflicts',sum(any(l[k]!=r[k] for k in ['image','metadata_sha','logo_sha']) for l,r in both))
    print('bound',sum(any('image' in x for x in (l,r)) for v,l,r,h in pairs),'wrong',sum(any('image' in x and x['image']!=v['expected'] for x in (l,r)) for v,l,r,h in pairs))
    print('dispatch',dist([abs(l['metadata_start']-r['metadata_start']) for v,l,r,h in pairs]),'offer',dist([h['delay'] for v,l,r,h in pairs]))
    print('flight',collections.Counter(x[2].get('logo_flight') for x in pairs))
    print('errors',*[collections.Counter((x[i].get('step'),x[i].get('error')) for x in pairs if not x[i]['ok']) for i in (1,2)])
    print('only cold, only early',sum(l['ok'] and not r['ok'] for v,l,r,h in pairs),sum(r['ok'] and not l['ok'] for v,l,r,h in pairs))
if __name__=='__main__':analyse(sys.argv[1])
