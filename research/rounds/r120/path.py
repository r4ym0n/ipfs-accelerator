"""Attribute only the first root-block winner in the foreground control request interval."""
import json,sys,statistics,collections
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
from accept import window,report
def classify(r,k,w):
    if r.get(k+'_flight')=='local_root':return 'local'
    t=r['t0']
    key=r['meta' if k=='metadata' else 'image']
    a=t+r[k+'_start']/1000
    b=t+r[k+'_end']/1000
    hits=[v for at,v in w[key] if a<=at<=b]
    if len(hits)!=1:return 'other'
    return {'QmaSDH':'HTTP','Qmdv6y':'WSS','12D3Ko':'WN6' if hits[0].startswith('12D3KooWN6') else 'other'}.get(hits[0][:6],'other')
def profile(paths):
    groups=collections.defaultdict(list)
    for p in paths:
        w=collections.defaultdict(list)
        for x in map(json.loads,(p/'winners.jsonl').read_text().splitlines()):
            w[x['rootBlock']].append((x['at']/1000000,x['winner']))
        for x in window(p):
            r=x.get('base',{})
            if not r.get('ok') or not r['meta']:continue
            pair='/'.join(classify(r,k,w) for k in ('metadata','logo'))
            groups[pair].append(x)
    for k,v in sorted(groups.items(),key=lambda e:-len(e[1])):
        s=report(v)
        print(k,len(v),*[tuple(s[a][j] for j in ('lt200','p50','success95')) for a in ('base','race')],s['faster'],s['delta50'])
if __name__=='__main__':profile(list(map(Path,sys.argv[1:])))
