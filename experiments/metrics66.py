from research_metrics import *
a=read(folder(66))
print(C(x['kind'] for x in a))
assert a[-1]['kind']=='end'
users={(x['token'],x['arm']):x for x in a if x['kind']=='user'}
hints={(x['token'],x['meta']):x for x in a if x['kind']=='hint'}
print('hint',C((x['mode'],x['status']) for x in hints.values()))
seen=set();groups=collections.defaultdict(list)
for x in a:
    if x['kind']!='chain' or not x['meta']:continue
    k=x['token'];m=x['meta']
    c,w=users[k,'control'],users[k,'hint']
    assert c['t0']==w['t0']==x['t0']
    h=hints.get((k,m))
    pair=c,w,h
    groups['all'].append(pair)
    groups['node'+str(w['node'])].append(pair)
    if m not in seen:groups['first'].append(pair)
    seen.add(m)
    groups[w.get('flight','failed')].append(pair)
assert len(groups['all'])*2==len(users)
print('valid hints',sum(bool(h) for c,w,h in groups['all']),'wrong',sum(h['image']!=c['image'] for c,w,h in groups['all'] if h and c['ok']))
print('hint minus T0',q((h['at']-w['t0'])*1000 for c,w,h in groups['all'] if h))
for label,g in groups.items():
    print(label,len(g))
    for i in (0,1):
        v=[r[i] for r in g]
        t=[r['logo_end'] for r in v if r['ok']]
        print(i,deadlines(t),q(t),C(x.get('error') for x in v if not x['ok']),C(x.get('path') for x in v))
    both=[(c,w) for c,w,_ in g if c['ok'] and w['ok']]
    ds=[w['logo_end']-c['logo_end'] for c,w in both]
    print('delta',q(ds),'wins',sum(x<0 for x in ds),'conflicts',sum(c['image']!=w['image'] or c['logo_sha']!=w['logo_sha'] for c,w in both))
