from collections import Counter,defaultdict
from pathlib import Path
import sys,statistics as st,math,json
def read(p):return list(map(json.loads,p.read_text().splitlines()))
def pct(xs):
    return [round(st.median(xs),3),round(sorted(xs)[math.ceil(len(xs)*.95)-1],3)] if xs else []
def score(rows):
    times=[x['logo_end'] for x in rows if x['ok']]
    return len(rows),[sum(v<=t for v in times) for t in [500,1000,3000,10000]],pct(times)
def compare(paths):
    jobs={x['token']:x for x in json.loads((paths[0].parent/'jobs.json').read_text())}
    users=defaultdict(dict)
    groups=defaultdict(list)
    for d in paths:
        e=read(d/'events.jsonl')
        print(d.name,[(x['arm'],x['peers']) for x in e if x['kind']=='node'],sum(x['kind']=='chain' for x in e))
        keys={(d,x['token']) for x in e if x['kind']=='chain' and x['meta']}
        for x in e:
            k=d,x.get('token')
            if x['kind']=='trigger':groups['first' if x['threshold']==1 else 'half'].append(k)
            if x['kind']!='user':continue
            a=x['arm']
            assert k not in users[a] and k in keys
            users[a][k]=x
            if x['ok'] and not d.name.startswith('live'):
                j=jobs[x['token']]
                assert x['image']==j['expected'] and x['logo_sha']==j['sha'] and x['logo_bytes']==j['size']
        assert all(k in users['base'] for k in keys)
    for a,rows in users.items():
        print(a,score(list(rows.values())),Counter(x.get('logo_flight') for x in rows.values()),Counter(x.get('error') for x in rows.values() if not x['ok']))
    b=users['base'];r=users['later' if groups else 'rolling']
    assert set(r)==(set(sum(groups.values(),[])) if groups else set(b))
    pairs=[k for k in r if r[k]['ok'] and b[k]['ok']]
    assert all(r[k][f]==b[k][f] for k in pairs for f in ('metadata_sha','image','logo_sha'))
    def dur(x):return x['logo_end']-x['logo_start']
    def show(name,ks):
        print(name,len(ks),'faster',sum(r[k]['logo_end']<b[k]['logo_end'] for k in ks),'delta',pct([r[k]['logo_end']-b[k]['logo_end'] for k in ks]),'image times',*[pct([dur(u[k]) for k in ks]) for u in (b,r)],'image delta',pct([dur(r[k])-dur(b[k]) for k in ks]))
    show('all',pairs)
    for name,keys in groups.items():
        print(name,'triggers',len(keys),'joined',Counter(r[k].get('logo_flight') for k in keys))
        ks=[k for k in keys if k in pairs and r[k].get('logo_flight')=='join_demand' and 0<r[k]['logo_written']<r[k]['logo_bytes']]
        show('partial',ks)
        print('B score',score([r[k] for k in keys]),'gap',pct([(r[k]['t0']-b[k]['t0'])*1000+r[k]['logo_end']-b[k]['logo_end'] for k in ks]))
    if not groups:
        show('large',[k for k in pairs if b[k]['logo_bytes']>1048576])
        print('only',sum(x['ok'] and not r[k]['ok'] for k,x in b.items()),sum(x['ok'] and not b[k]['ok'] for k,x in r.items()))
if __name__=='__main__':compare(list(map(Path,sys.argv[1:])))
