"""End-to-end from WS callback to last byte. Missing and failed events cost infinity."""
import sys,json,math,statistics
from pathlib import Path

def window(d):
    events=[json.loads(line) for line in (d/'events.jsonl').read_text().splitlines()]
    if not any(e.get("kind")=="subscription" and "end" in e for e in events):raise ValueError("unfinished window")
    nodes={r['arm']:r['peers'] for r in events if r['kind']=='node'}
    if any(nodes.get(a,0)<=0 for a in ('base','pool')):raise ValueError(f'{d} startup {nodes}')
    rows={}
    for r in events:
        if r['kind']=='chain':
            assert r['token'] not in rows
            rows[r['token']]={'event':r}
        if r['kind']=='user':
            x=rows[r['token']]
            assert r['arm'] not in x and r['meta']==x['event']['meta'] and r['t0']==x['event']['t0']
            if r['ok']:
                assert 0<=r['metadata_end']<=r['logo_start']<=r['logo_end']<=10000
                assert r['logo_bytes']>0 and r['metadata_bytes']>0
            x[r['arm']]=r
    for x in rows.values():
        if all(x.get(a,{}).get('ok') for a in ('base','race')):
            assert all(x['base'][k]==x['race'][k] for k in ('image','metadata_sha','logo_sha'))
    return list(rows.values())

def score(rows,a):
    values=[r[a]['logo_end'] if r.get(a,{}).get('ok') else math.inf for r in rows]
    good=sorted(t for t in values if math.isfinite(t))
    def med(ts):
        return round(statistics.median(ts),2) if ts and math.isfinite(statistics.median(ts)) else None
    return [len(values),len(good),sum(t<200 for t in good),med(values),med(good),round(good[math.ceil(.95*len(good))-1],1) if good else None,bool(values and statistics.median(values)<200)]

def report(name,rows):
    print(name,*[score(rows,a) for a in ('base','race')])

if __name__=='__main__':
    allrows=[]
    for d in map(Path,sys.argv[1:]):
        rows=window(d)
        report(d.name,[x for x in rows if x['event']['meta']])
        allrows.extend(rows)
    rows=sorted(allrows,key=lambda r:r['event']['t0'])
    report('all-chain',rows)
    rows=[x for x in rows if x['event']['meta']]
    report('eligible',rows)
    first={}
    images={}
    for x in rows:
        first.setdefault(x['event']['meta'],x)
        im=x.get('race',{}).get('image') or x.get('base',{}).get('image')
        if im:images.setdefault(im,x)
    report('first-meta',list(first.values()))
    report('first-known-image',list(images.values()))
    for state in sorted({x.get('race',{}).get('metadata_flight') or 'unknown' for x in rows}):
        report(state,[x for x in rows if (x.get('race',{}).get('metadata_flight') or 'unknown')==state])
