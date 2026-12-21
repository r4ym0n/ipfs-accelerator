from stats import *
a,b=[load(Path(d)) for d in sys.argv[1:]]
p=next(p for p in a[1] if p.startswith('12D3KooWN6PX'))
for v in [a,b]:
    k,h,addr=v
    print('first',pct([min(x[c] for x in h.values() if c in x) for c in k if any(c in x for x in h.values())]),'old',pct(list(h[p].values())))
print('ids',len(set(a[1])|set(b[1])),len(set(a[1])&set(b[1])),'unique coverage',len(set(a[1][p])|set(b[1][p])))
for role in ['meta','image','child']:
    counts=Counter()
    for d in Path('runs/r97').glob('*-*'):
        users=[r for r in map(json.loads,(d/'events.jsonl').read_text().splitlines()) if r.get('arm')=='third' and r['kind']=='user']
        labels={r[f]:f for r in users for f in ['meta','image']}
        for x in map(json.loads,(d/'third/demand/peer.jsonl').read_text().splitlines()):
            if x.get('result')=='block' and labels.get(x['cid'],'child')==role:counts[x['peer'][:10]]+=1
    print(role,counts)
