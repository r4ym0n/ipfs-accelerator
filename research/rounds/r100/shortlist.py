from rank import *
root=Path('runs/r100')
a,b=[load(root/d) for d in ['a','b']]
known=Path('research/rounds/r97/third.sh').read_text().split('-peers ')[1].split()[0].split(',')
def score(p):
    return min(len(v[1].get(p,{})) for v in [a,b]),sum(len(v[1].get(p,{})) for v in [a,b])
targets=known[:2]
for p in sorted(a[1],key=lambda p:(*[-v for v in score(p)],p)):
    if not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{40,65}',p) or any(p in x for x in known):continue
    same=set(a[2][p])&set(b[2][p])
    if not same or score(p)[0]<4:continue
    ip=sorted(same)[0]
    if not all(any(v[0][cid]=='image' for cid in v[1][p]) for v in [a,b]):continue
    targets.append('/ip4/'+ip+'/tcp/4001/p2p/'+p)
    print(p[:13],score(p),ip)
    if len(targets)==6:break
used=set(a[0])|set(b[0]);jobs=[]
for d in ['runs/r96/rev-j4v4o888','runs/r93/rev-hmzwd15_']:
    for x in map(json.loads,(Path(d)/'events.jsonl').read_text().splitlines()):
        if not x.get('ok') or x['meta'] in used or x['image'] in used:continue
        used.update([x['meta'],x['image']]);jobs.extend([x['meta'],x['image']])
assert len(jobs)>=12 and len(targets)>=3
(root/'plan.json').write_text(json.dumps(dict(targets=targets,jobs=jobs[:12])))
