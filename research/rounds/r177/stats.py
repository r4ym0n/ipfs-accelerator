import json,glob,hashlib,collections,statistics,math
from pathlib import Path
base=Path('runs/r177')
ids=(base/'ids').read_text().splitlines()
rows=list(map(json.loads,open(base/'pairs.jsonl')))
lookup={(x['arm'],x['i']):x for x in rows}
assert len(lookup)==100
logs={x['cid']:x['winner'] for x in map(json.loads,open(next(base.glob('*/engine.log')))) if x.get('msg')=='gateway_read'}
def val(x):
    return x['ms'] if 'sha' in x else math.inf
def median(v):
    return statistics.median(v) if v else None
for a in 'AB':
    z=[x for x in rows if x['arm']==a]
    ok=[x for x in z if 'sha' in x]
    print(a,collections.Counter(x['fmt'] for x in ok),[sum(val(x)<=s for x in z) for s in (500,1000,3000,5000,10000)],'late',[x['i'] for x in z if val(x)>5000],'fail',[x['i'] for x in z if 'sha' not in x])
    print('p50,p95',median([val(x) for x in ok]),sorted(val(x) for x in ok)[math.ceil(len(ok)*.95)-1])
    print('groups',[(len(g),sum(val(x)<=5000 for x in g)) for g in [[x for x in z if ids[x['i']-1].startswith(p)] for p in ('Qm','bafk','bafy')]])
diff=[]
seen=collections.Counter()
winners=collections.Counter()
for i,c in enumerate(ids,1):
    a,b=[lookup[t,i] for t in 'AB']
    if 'sha' in a and 'sha' in b:
        assert a['sha']==b['sha']
        diff.append(b['ms']-a['ms'])
    seen[val(a)<=5000,val(b)<=5000]+=1
    winners[logs.get(c),val(b)<=5000]+=1
print(seen,winners,'paired',len(diff),median(diff))
refs={hashlib.sha256(c.encode()).hexdigest():i for i,c in enumerate(ids,1)}
print('R174 image matches',[(refs[x['ref']],x['site'],x['ts']) for x in map(json.loads,open('runs/r174/events.jsonl')) if x.get('ref') in refs][:10])
print('fails before header',[sum(x['arm']==t and val(x)>5000 and x.get('header',math.inf)>5000 for x in rows) for t in 'AB'])
with open(base/'compare.jsonl','w') as f:
    for i,c in enumerate(ids,1):
        a,b=[lookup[t,i] for t in 'AB']
        print(json.dumps([i,a.get('sha') and a['ms'],b.get('sha') and b['ms'],logs.get(c),a.get('fmt',b.get('fmt')),a.get('sha',b.get('sha'))]),file=f)
