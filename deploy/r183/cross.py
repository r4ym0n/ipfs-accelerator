import json,statistics
from pathlib import Path
d=Path('runs/r183')
def load(name):
    return {k:(t,a,b) for k,t,a,b in map(json.loads,open(d/(name+'.jsonl')))}
v,h=load('audit'),load('hk')
common=set(v)&set(h)
print('VM/HK/common',len(v),len(h),len(common))
for arm in [1,2]:
    pairs=[(v[k][arm],h[k][arm]) for k in common]
    print('arm',arm,'complete VM,HK,both',sum(a[0]!=None for a,b in pairs),sum(b[0]!=None for a,b in pairs),sum(a[0]!=None and b[0]!=None for a,b in pairs))
    for stage in [1,2]:
        z=[(a[stage],b[stage]) for a,b in pairs if a[stage] and b[stage]]
        print('stage',stage,'pairs',len(z),'different',sum(a!=b for a,b in z))
