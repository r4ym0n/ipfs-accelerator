"""Score independent mint ledger. Omitted responses always count as failures."""
import sys, json
from collections import Counter
from pathlib import Path
from statistics import median
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r137'))
from score import distribution,quantile,read
def score(files):
    results={}
    for path in files:
        for x in read(Path(path)):
            m=x['token']
            if 'arm' not in x:
                results.setdefault(m,dict(event=x,path=path))
            elif results[m]['path']==path:
                results[m][x['arm']]=x
    out={'kinds':dict(Counter(r['event']['uri'] for r in results.values()))}
    seen=set()
    groups={'all':list(results.values()),'ipfs':[],'first_image':[]}
    for r in results.values():
        if r['event']['meta']:
            groups['ipfs'].append(r)
        c=r.get('A',{}).get('image') or r.get('B',{}).get('image')
        if c and c not in seen:
            seen.add(c)
            groups['first_image'].append(r)
    for g,rs in groups.items():
        d=out[g]={}
        dif=[]
        conflict=0
        for a in 'AB':
            values=[r.get(a,{}).get('ms') for r in rs]
            ms=[float('inf') if v is None else v for v in values]
            d[a]=distribution(ms)
            d[a]['p90']=quantile(ms,.9)
            d[a]['meta_p50']=quantile([r[a]['meta_ms'] for r in rs if 'meta_ms' in r.get(a,{})],.5)
            d[a]['image_p50']=quantile([r[a]['ms']-r[a]['meta_ms'] for r in rs if 'meta_ms' in r.get(a,{}) and r[a]['ms'] is not None],.5)
            d[a]['meta_ok']=sum('meta_sha' in r.get(a,{}) for r in rs)
            d[a]['dispatch95']=quantile([r[a]['start'] for r in rs if a in r],.95)
        for r in rs:
            a,b=(r.get(k,{}) for k in 'AB')
            if any(k in a and k in b and a[k]!=b[k] for k in ('meta_sha','logo_sha')):
                conflict+=1
            elif all(v.get('ms') is not None for v in [a,b]):
                dif.append(a['ms']-b['ms'])
        d.update(conflict=conflict,paired=len(dif),faster=sum(x>0 for x in dif),
                 saved=round(median(dif),2) if dif else None)
    return out
if __name__=='__main__':
    print(json.dumps(score(sys.argv[1:]),indent=2))
