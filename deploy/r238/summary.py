"""Summarize a single-node switchback, counting failures in every denominator."""
from pathlib import Path
from collections import Counter
import sys,json,math,statistics

def rows(path):
    if not path.exists():
        return []
    out=[]
    for line in path.read_text().splitlines():
        if line.startswith('{'):
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
    return out

def stats(samples):
    times=sorted(r['ms'] if r.get('decoded') and not r.get('error') else math.inf for r in samples)
    n=len(samples)
    def ms(x):
        return round(x,2) if math.isfinite(x) else None
    if not n:
        return dict(n=0)
    return dict(n=n,within_ms={v:sum(t<=v for t in times) for v in (500,1000,3000,5000)},
                missing_5s=sum(t>5000 for t in times),p50_ms=ms(statistics.median(times)),
                p95_ms=ms(times[math.ceil(.95*n)-1]),p99_ms=ms(times[math.ceil(.99*n)-1]),
                errors=Counter(r.get('error','undecoded') for r in samples if r.get('error') or not r.get('decoded')))

def summarize(name):
    folder=Path('runs')/name
    data=rows(Path('runs')/(name+'.log'))
    warm=rows(folder/'warmer.log')
    known={r.get(k) for r in warm for k in ('meta_cid','image_cid') if r.get('event')=='preheat'}-{None,''}
    seen=set()
    samples=[]
    for r in sorted(data,key=lambda r:r.get('received',r['utc'])):
        if r['event']=='transition':
            if r.get('cid'):
                seen.add(r['cid'])
        if r['event']!='sample':
            continue
        refs={r.get('cid'),r.get('image')}-{None,''}
        r['repeat']=bool(refs & seen)
        r['carry']=r['phase']=='A2' and bool(refs & known)
        seen.update(refs)
        samples.append(r)
    ends={r['phase']:r['feed_gap_s'] for r in data if r['event']=='end'}
    ids=[r['identity'] for r in data if 'identity' in r]
    result=dict(complete=len(ids)==2 and ids[0]==ids[1] and len(ends)==4,
                seconds={r['phase']:r['seconds'] for r in data if r['event']=='begin'},feed_gaps_s=ends,
                unparsed=Counter(str(r['phase']) for r in data if r['event']=='unparsed'),
                warmer=Counter(r.get('event') for r in warm if r.get('event') in ('feed_connected','feed_reconnect','preheat')),
                preheat_ok=sum(r.get('ok') is True for r in warm if r.get('event')=='preheat'))
    for phase in ('A1','B1','B2','A2','A','B'):
        sample=[r for r in samples if r['phase'].startswith(phase)]
        result[phase]=dict(all=stats(sample),first_observed=stats([r for r in sample if not r['repeat'] and not r['carry']]),
                           repeats=sum(r['repeat'] for r in sample),prior_preheat_refs=sum(r['carry'] for r in sample))
    return result

if __name__=='__main__':
    print(json.dumps(summarize(sys.argv[1]),indent=2))
