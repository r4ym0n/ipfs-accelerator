"""Live reader metrics. Elapsed from chain receipt, independent of fetchd pin counters."""
import sys,statistics,collections,json,math
from pathlib import Path
C=collections.Counter
def q(v):
    s=sorted(v)
    return [len(s),round(statistics.median(s),2),round(s[math.ceil(.95*len(s))-1],2)] if s else [0]
def group(label,pairs):
    print(label,len(pairs))
    for i in (0,1):
        u=[p[i] for p in pairs]
        t=[x['logo_end'] for x in u if x['ok']]
        print(i,[sum(v<=k for v in t) for k in (500,1000,3000,10000)],q(t),C(x.get('error') for x in u if not x['ok']))
        print('meta',C(r.get('metadata_flight') for r in u),'logo',C(r.get('logo_flight') for r in u))
    both=[(a,b) for a,b in pairs if a['ok'] and b['ok']]
    print('conflicts',sum(any(a[k]!=b[k] for k in ('image','metadata_sha','logo_sha')) for a,b in both))
    for key in ['metadata_end','logo_end']:
        ds=[b[key]-a[key] for a,b in both]
        print(key,'delta',q(ds),'wins',sum(x<0 for x in ds))
def main(d):
    a=list(map(json.loads,(Path(d)/'events.jsonl').open()))
    print(C(x['kind'] for x in a))
    assert a[0]['kind']=='start' and a[-1]['kind']=='end'
    print('peers',a[0]['control'],a[0]['warm'],'queue',a[-1]['queue'])
    print('service activity',C(a[-1]['counters'])-C(a[0]['counters']))
    v={(x['token'],x['arm']):x for x in a if x['kind']=='user'}
    pairs=[];fresh=[];seen=set()
    for x in a:
        if x['kind']!='chain' or not x['meta']:continue
        pair=tuple(v[x['token'],k] for k in ['control','warm'])
        assert all(u['meta']==x['meta'] and u['t0']==x['t0'] for u in pair)
        if x['meta'] not in seen:fresh.append(pair)
        pairs.append(pair);seen.add(x['meta'])
    assert len(v)==len(pairs)*2
    group('valid',pairs);group('first meta',fresh)
    print('dispatch',q(r['metadata_start'] for r in v.values() if 'metadata_start' in r))
if __name__=='__main__':main(sys.argv[1])
