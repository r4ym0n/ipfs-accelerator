import json,statistics as st,math
from pathlib import Path
from collections import Counter
def read(f):return list(map(json.loads,f.read_text().splitlines()))
def bundle(n):
    result=[]
    dirs=sorted(Path('runs/r'+str(n)).glob('*-*'),key=lambda p:p.name.startswith('rev'))
    for d in dirs:
        arm='race' if n==109 else 'third'
        ev=read(d/'events.jsonl')
        a,b=[{x['token']:x for x in ev if x['kind']=='user' and x['arm']==name} for name in ('base',arm)]
        expected={x['token'] for x in ev if x['kind']=='chain' and x['meta']}
        assert set(a)==set(b)==expected
        for k,x in a.items():
            y=b[k]
            if x['ok'] and y['ok']:assert all(x[f]==y[f] for f in ['logo_sha','metadata_sha','image'])
            def finish(r):return r['logo_end'] if r['ok'] else None
            result.append(dict(m=k,c=x['meta'],w=d.name,i=x.get('image',y.get('image','')),a=finish(x),b=finish(y),t=x['t0'],route='/'.join(y.get(s+'_winner','–') for s in ['metadata','logo']) if n==109 else '',err=' / '.join(r.get('error','') for r in [x,y] if not r['ok'])))
    out=sorted(result,key=lambda x:x['t'])
    for f in ['c','i']:
        seen=set()
        for r in out:
            r['new'+f]=bool(r[f] and r[f] not in seen);seen.add(r[f])
        subset=[r for r in out if r['new'+f]]
        print(n,f,len(subset),[(len(t),st.median(t)) if t else None for key in ['a','b'] for t in [[r[key] for r in subset if r[key]!=None]]])
    return out
data={str(n):bundle(n) for n in [106,107,109]}
page=Path('research/rounds/r109/view.html').read_text().replace('@@DATA@@',json.dumps(data).replace('<','\\u003c'))
Path('docs/results/r109.html').write_text(page)
