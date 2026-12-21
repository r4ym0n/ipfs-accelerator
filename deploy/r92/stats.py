from pathlib import Path
from collections import Counter,defaultdict
import statistics as st,json,sys,math
def read(p):return list(map(json.loads,p.read_text().splitlines()))
def pct(vals):
    return [round(st.median(vals),2),round(sorted(vals)[math.ceil(.95*len(vals))-1],2)] if vals else []
def score(rows):
    t=[x['logo_end'] for x in rows if x['ok']]
    return len(rows),[sum(v<=limit for v in t) for limit in [200,500,1000,3000,10000]],pct(t)
def analyze(ds,detail=False):
    data=defaultdict(dict)
    unique=set()
    count=0
    for d in ds:
        events=read(d/'events.jsonl')
        keys={r['token'] for r in events if r['kind']=='chain' and r['meta']}
        count+=len(keys)
        print(d.name,'peers',[r['peers'] for r in events if r['kind']=='node'],'mints',sum(r['kind']=='chain' for r in events),len(keys))
        for a in ('base','pool'):
            u={r['token']:r for r in events if r['kind']=='user' and r['arm']==a}
            assert set(u)==keys
            rows=read(d/a/'demand/peer.jsonl')
            sample={x['cid'] for x in rows if x.get('probe')}
            asks=[x for x in rows if 'result' in x and not x.get('probe')]
            metrics=[x for x in rows if 'sample' in x or 'ping' in x]
            seen=set()
            for x in sorted(u.values(),key=lambda x:x['t0']):
                k=d,x['token']
                data[a][k]=x
                if x['meta'] not in seen and x['meta'] not in sample and x.get('image') not in sample and a=='base':unique.add(k)
                seen.add(x['meta'])
            if detail:
                print(a,score(list(u.values())),Counter(x.get('error') for x in u.values() if not x['ok']),'probe overlap',len([x for x in u.values() if x['meta'] in sample or x.get('image') in sample]))
                inbound={(x['slot'],x['peer'],x['conn'],x['in']) for x in rows if 'in' in x}
                print('matched streams',sum((x['slot'],x['peer'],x['conn'],x['cid']) in inbound for x in asks if x['result']=='block'),sum(x['result']=='block' for x in asks))
                for key in sorted({(x['peer'],x['slot']) for x in metrics+asks}):
                    ms=[x for x in metrics if (x['peer'],x['slot'])==key]
                    vs=[x.get('ping',x.get('sample'))/1000 for x in ms]
                    ar=[x for x in asks if (x['peer'],x['slot'])==key]
                    print(key[0][:4],key[1],set(x['ip'].split('/')[2] for x in ms+ar if x['ip']),len(vs),sum(v>0 for v in vs),pct([v for v in vs if v]),Counter(x['result'] for x in ar),pct([x['us']/1000 for x in ar if x['result']=='block']))
    b,r=data['base'],data['pool']
    assert len(b)==len(r)==count
    for keys in [set(b),unique]:
        pairs=[k for k in keys if b[k]['ok'] and r[k]['ok']]
        conflicts=[k for k in pairs if any(b[k][f]!=r[k][f] for f in ['image','metadata_sha','logo_sha'])]
        print('scores',*[score([x[k] for k in keys]) for x in [b,r]])
        print('paired',len(pairs),'conflicts',len(conflicts),'faster',sum(r[k]['logo_end']<b[k]['logo_end'] for k in pairs),'delta',pct([r[k]['logo_end']-b[k]['logo_end'] for k in pairs]))
        assert not conflicts
if __name__=='__main__':analyze(list(map(Path,sys.argv[1:])),True)
