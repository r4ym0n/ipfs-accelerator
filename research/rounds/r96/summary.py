from pathlib import Path
import sys,collections,statistics,json,math
def pct(t):
    return [round(statistics.median(t),1),round(sorted(t)[math.ceil(len(t)*.95)-1],1)] if t else []
def score(rows):
    ts=[r['logo_end'] for r in rows if r['ok']]
    return [len(rows),*[sum(x<=t for x in ts) for t in (200,500,1000,3000,10000)],*pct(ts)]
def summary(paths):
    data=collections.defaultdict(dict)
    total=0
    for d in paths:
        rows=[json.loads(x) for x in (d/'events.jsonl').read_text().splitlines()]
        keys={x['token'] for x in rows if x['kind']=='chain' and x['meta']}
        total+=len(keys)
        for r in rows:
            if r['kind']=='user':
                k=(d,r['token'])
                assert k not in data[r['arm']] and r['token'] in keys
                data[r['arm']][k]=r
    assert total and all(len(data[a])==total for a in ['base','race'])
    result={}
    for a,v in data.items():
        result[a]=score(list(v.values()))
    conflicts=0
    for k in data['base']:
        ok=[x[k] for x in data.values() if x[k]['ok']]
        if len({(x['metadata_sha'],x['image'],x['logo_sha']) for x in ok})>1:conflicts+=1
    result['conflicts']=conflicts
    for a in ['race']:
        b,r=data['base'],data[a]
        keys=[k for k in b if b[k]['ok'] and r[k]['ok']]
        delta=[r[k]['logo_end']-b[k]['logo_end'] for k in keys]
        result[a+'_vs_base']=[len(keys),sum(x<0 for x in delta),*pct(delta)]
    warm=data['race']
    for state in ['local_root','join','start']:
        result[state]=score([x for x in warm.values() if (x.get('metadata_flight') or '').startswith(state)])
    result['race_errors']=dict(collections.Counter(r.get('error') for r in warm.values() if not r['ok']))
    result['first_meta']={}
    for a,v in data.items():
        seen=set();first=[]
        for x in sorted(v.values(),key=lambda y:y['t0']):
            if x['meta'] not in seen:first.append(x)
            seen.add(x['meta'])
        result['first_meta'][a]=score(first)
    result['routes']=dict(collections.Counter(x['metadata_winner']+'_'+x['logo_winner'] for x in warm.values() if x['ok']))
    return result
if __name__=='__main__':print(json.dumps(summary(list(map(Path,sys.argv[1:])))))
