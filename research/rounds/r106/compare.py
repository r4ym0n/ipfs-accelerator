from pathlib import Path
import sys,json,statistics as st,math
from collections import Counter,defaultdict
def pct(xs):
    return [round(st.median(xs),1),round(sorted(xs)[math.ceil(len(xs)*.95)-1],1)] if xs else []
def read(f):return list(map(json.loads,f.read_text().splitlines()))
def measure(paths):
    users=defaultdict(dict)
    for d in paths:
        ev=read(d/'events.jsonl')
        assert any('end' in x for x in ev)
        keys={x['token'] for x in ev if x['kind']=='chain' and x['meta']}
        print(d.name,[x['peers'] for x in ev if x['kind']=='node'],sum(x['kind']=='chain' for x in ev),len(keys))
        for a in ['base','third']:
            u={x['token']:x for x in ev if x['kind']=='user' and x['arm']==a}
            assert set(u)==keys
            users[a].update({(d,k):v for k,v in u.items()})
            rows=read(d/a/'demand/peer.jsonl')
            for peer in ['12D3KooWN6','Qmdv6']:
                rr=[x for x in rows if x.get('peer','').startswith(peer)]
                print(a,peer,set(x['ip'] for x in rr if x.get('ip')),pct([x['ping']/1000 for x in rr if x.get('ping')]),Counter(x['result'] for x in rr if 'result' in x),pct([x['us']/1000 for x in rr if x.get('result')=='block']))
            http=[x for x in rows if 'http' in x]
            if http:
                print('http',Counter((x['http'],x['code']) for x in http),pct([x['us']/1e3 for x in http if x['http']=='verified']),Counter(x['winner'][:6] for x in rows if 'winner' in x))
    b,t=users.values()
    for a,group in users.items():
        times=[x['logo_end'] for x in group.values() if x['ok']]
        print(a,len(group),[sum(x<=v for x in times) for v in (200,500,1000,3000,10000)],pct(times),Counter(x['error'] for x in group.values() if not x['ok']))
    both=[k for k in b if b[k]['ok'] and t[k]['ok']]
    conflicts=sum(any(b[k][f]!=t[k][f] for f in ('image','logo_sha','metadata_sha')) for k in both)
    delta=[t[k]['logo_end']-b[k]['logo_end'] for k in both]
    print('pairs',len(both),sum(x<0 for x in delta),pct(delta),'conflicts',conflicts,'exclusive',*[sum(a[k]['ok'] and not other[k]['ok'] for k in b) for a,other in [(b,t),(t,b)]])
    assert not conflicts
if __name__=='__main__':measure(list(map(Path,sys.argv[1:])))
