from stats import *
d=read(Path('runs/r98/index.jsonl'))
ev=read(Path('runs/r96/rev-luznfuyn/events.jsonl'))
for k in ['meta','image']:
    cids={x[k] for x in ev if x.get('ok')}
    subset=[x for x in d if x['cid'] in cids]
    print(k,len(cids),len(subset),Counter(x['status'] for x in subset),Counter(p[:10] for r in subset for p in r['peers']))
print('query ms',pct([x['ms'] for x in d]))
