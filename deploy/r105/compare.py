from pathlib import Path
import sys,json,statistics as st,math
from collections import Counter,defaultdict
def pct(xs):
    return [round(st.median(xs),1),round(sorted(xs)[math.ceil(len(xs)*.95)-1],1)] if xs else []
def read(f):return list(map(json.loads,f.read_text().splitlines()))
def main(ds):
    users=defaultdict(dict);trace=[];roots=set();total=0
    for d in ds:
        rows=read(d/'events.jsonl')
        keys={r['token'] for r in rows if r['kind']=='chain' and r['meta']}
        assert any('end' in r for r in rows)
        print(d.name,[r['peers'] for r in rows if r['kind']=='node'],sum(r['kind']=='chain' for r in rows),len(keys))
        total+=len(keys)
        for x in rows:
            if x['kind']=='user':
                users[x['arm']][d,x['token']]=x
                roots.update([x['meta'],x.get('image')])
        t=read(d/'third/demand/peer.jsonl')
        trace.extend(t)
        fb=[x for x in t if x.get('peer','').startswith('12D3KooWPudrX')]
        print('candidate',set(x.get('ip') for x in fb if x.get('ip')),pct([x['ping']/1e3 for x in fb if x.get('ping')]),Counter(x['result'] for x in fb if 'result' in x),'inbound',sum('in' in x for x in fb))
    b,r=users['base'],users['third']
    assert len(b)==total and set(b)==set(r)
    for a in ['base','third']:
        u=users[a].values()
        vals=[x['logo_end'] for x in u if x['ok']]
        print(a,[sum(t<=v for t in vals) for v in [200,500,1000,3000,10000]],pct(vals),Counter(x['error'] for x in u if not x['ok']))
    ks=[k for k in b if b[k]['ok'] and r[k]['ok']]
    assert all(b[k][f]==r[k][f] for k in ks for f in ['image','metadata_sha','logo_sha'])
    dif=[r[k]['logo_end']-b[k]['logo_end'] for k in ks]
    print('pairs',len(ks),sum(x<0 for x in dif),pct(dif),'only base',sum(b[k]['ok'] and not r[k]['ok'] for k in b),'only third',sum(r[k]['ok'] and not b[k]['ok'] for k in b))
    for p in sorted(set(x['peer'] for x in trace if 'peer' in x)):
        v=[x for x in trace if x.get('peer')==p]
        print(p[:10],Counter(x['result'] for x in v if 'result' in x),'sent',sum(bool(x.get('sent')) for x in v),'all_in',sum('in' in x for x in v),'in_roots',sum(x['in'] in roots for x in v if 'in' in x))
if __name__=='__main__':main(list(map(Path,sys.argv[1:])))
