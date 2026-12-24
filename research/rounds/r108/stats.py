import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r106'))
from compare import *
def main(ds):
    agg=defaultdict(list);pairs=[];states=Counter()
    for d in ds:
        info,*rows=read(d/'routing.jsonl');print(d.name,info,len(rows))
        trace=read(d/'base/demand/peer.jsonl')
        for x in rows:
            agg[x['delay']].append(x)
            if x['delay']!=0:continue
            c=x['cid'];t0=x['at']
            v=[r for r in trace if r.get('cid')==c and r['result']=='block' and r['at']>=t0]
            put=[r['at'] for r in trace if r.get('put')==c and r['at']>=t0]
            if not put or not v:states['no_direct']+=1;continue
            p=v[0]['peer']
            found=[r['found'][p] for r in rows if r['cid']==c and p in r['found']]
            t=min(put)
            states[p[:10],'found later' if found and t<min(found) else 'seen first' if found else 'not seen']+=1
            pairs.append(((t-t0)/1e3,(min(x['found'].values())-t0)/1e3 if x['found'] else None))
    for offset,v in sorted(agg.items()):
        print(offset,len(v),'timeouts',sum(x['timeout'] for x in v),'arrival',pct([(x['start']-x['at'])/1e3-offset*1000 for x in v]),'nonempty',sum(bool(x['found']) for x in v),'WN6',sum(any(p.startswith('12D3KooWN6') for p in x['found']) for x in v),'pin',sum(any(p.startswith('Qmdv6') for p in x['found']) for x in v))
    print(states,'all direct',len(pairs),pct([u for u,v in pairs]),'both',sum(v is not None for u,v in pairs),'earlier',sum(v is not None and u<v for u,v in pairs),'delta',pct([v-u for u,v in pairs if v is not None]))
main(list(map(Path,sys.argv[1:])))
