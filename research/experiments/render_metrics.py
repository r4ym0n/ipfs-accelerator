"""Strict public image and same-row mint joins for an independent chain run."""
import hashlib,json,sys
from collections import defaultdict,Counter
from pathlib import Path
from pump_ab import q

def analyse(d,b):
    r=list(map(json.loads,(d/'rows.jsonl').open()))
    ev=list(map(json.loads,(b/'events.jsonl').open()))
    lo=max(next(x['at'] for x in r if 'begin'in x),next(x['start'] for x in ev if x['kind']=='chain' and 'start'in x))
    hi=min(next(x['at'] for x in r if 'end'in x),next(x['end'] for x in ev if x['kind']=='chain' and 'end'in x))
    assert hi>lo
    chain={x['token']:x['t0'] for x in ev if x['kind']=='request' and lo<=x['t0']<=hi}
    keys={hashlib.sha256(k.encode()).hexdigest()[:32]:k for k in chain}
    pic={};links=defaultdict(dict);bodies={};count=Counter()
    for x in r:
        if 'pic'in x:
            count[x['pic']]+=1
            pic.setdefault(x['pic'],x['at'])
        if 'body'in x:bodies.setdefault(x['body'],x)
        if 'row'in x:
            for v in x['links']:links[x['row']].setdefault(v,x['at'])
    out={}
    for h,msg in links.items():
        if len(msg)!=1 or count[h]!=1 or h not in bodies:continue
        v,t=next(iter(msg.items()))
        if v not in keys or not lo<=pic[h]<=bodies[h]['at']<=hi or not lo<=t<=hi:continue
        k=keys[v]
        ready=max(t,bodies[h]['at'])
        if k not in out or ready<out[k][0]:out[k]=(ready,t,h)
    print('window',round(hi-lo,2),'chain',len(chain),'unique strict',len(out),'mime',Counter(bodies[h]['mime'] for _,_,h in out.values()))
    for label,xs in [('link-chain',[(v[1]-chain[k])*1000 for k,v in out.items()]),('ready-chain',[(v[0]-chain[k])*1000 for k,v in out.items()])]:
        print(label,len(xs),sum(v<0 for v in xs),q(xs))
    for arm in ('base','merged'):
        u={x['token']:x for x in ev if x['kind']=='user' and x['arm']==arm and x['ok'] and x['token'] in chain}
        both=u.keys()&out.keys()
        print(arm,'loaded',len(u),'both',len(both),'same bytes',sum(u[k]['logo_sha']==bodies[out[k][2]]['sha'] for k in both))
        for label,i,ref in [('binding',1,'logo_start'),('ready',0,'logo_start'),('ready',0,'logo_end')]:
            xs=[(out[k][i]-chain[k])*1000-u[k][ref] for k in both]
            print(label,ref,sum(x<0 for x in xs),q(xs))
if __name__=='__main__':analyse(*map(Path,sys.argv[1:]))
