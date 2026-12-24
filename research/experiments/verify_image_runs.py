"""Validate immutable VM observations and summarize matched deadline outcomes."""
from collections import Counter
import sys,json,statistics
from pathlib import Path
def check(d):
    r=list(map(json.loads,(d/'events.jsonl').open()))
    assert r[-1]['kind']=='end'
    pairs={x['token']:x for x in r if x['kind']=='pair'}
    users={(x['arm'],x['token']):x for x in r if x['kind']=='user'}
    hints={x['token']:x for x in r if x['kind']=='hint'}
    assert len(pairs)==len(hints)==r[-1]['n']==len(users)//2>0
    assert sum(x['kind']=='user' for x in r)==2*len(pairs)
    answer={}
    for m,p in pairs.items():
        l=users['base' if p['warm']=='merged' else 'merged',m]
        b=users[p['warm'],m]
        for x in (l,b):
            assert x['t0']==p['t0'] and x['meta']==p['meta']
            if x['ok']:assert x['metadata_start']<=x['metadata_end']<=x['logo_start']<=x['logo_end']<=10000
        answer[m]=(l,b,p,hints[m])
    return answer
def main(paths):
    outputs=[check(Path(p)) for p in paths]
    overlap=set.intersection(*(set(a) for a in outputs))
    print('distinct',len(set.union(*(set(a) for a in outputs))),'overlap',len(overlap))
    for name,groups in [('all',[pair for a in outputs for pair in a.values()]),('intersection',[a[k] for a in outputs for k in overlap])]:
        if not groups:continue
        print(name,len(groups))
        for i in [0,1]:
            print(i,[sum(x[i]['ok'] and x[i]['logo_end']<=t for x in groups) for t in (500,1000,3000,10000)])
        both=[(l,b) for l,b,_,_ in groups if l['ok'] and b['ok']]
        ds=[b['logo_end']-l['logo_end'] for l,b in both]
        print('paired/wins/median',len(ds),sum(z<0 for z in ds),round(statistics.median(ds),1) if ds else None,
              'conflicts',sum(any(l[k]!=b[k] for k in ('metadata_sha','logo_sha','image')) for l,b in both))
        print('offers',Counter(h['err'] or 'ok' for _,_,_,h in groups))
    if len(outputs)==2:
        print('same roles',sum(outputs[0][k][2]['warm']==outputs[1][k][2]['warm'] for k in overlap))
if __name__=='__main__':main(sys.argv[1:])
