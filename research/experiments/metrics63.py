from research_metrics import *

def report(path):
    rows=read(path)
    print(path.name,C(x['kind'] for x in rows))
    assert rows[-1]['kind']=='end'
    users={(x['token'],x['arm']):x for x in rows if x['kind']=='user'}
    groups=collections.defaultdict(list)
    prior=set()
    n=0
    for p in rows:
        if p['kind']!='pair':continue
        n+=1
        a,b=(users[p['token'],k] for k in ('control','race'))
        assert a['t0']==b['t0']==p['t0']
        for group in ['all',p['group']]:
            groups[group].append((a,b))
        if p['meta'] not in prior:groups['first'].append((a,b))
        prior.add(p['meta'])
    assert len(users)==n*2
    print('hint statuses',C((r['source'],r['status']) for r in rows if r['kind']=='hint'))
    print('signal with image',sum(bool(r['images']) for r in rows if r['kind']=='signal'))
    for group,pairs in groups.items():
        print(group,len(pairs),C((b.get('path'),b.get('flight')) for a,b in pairs))
        for i in [0,1]:
            ts=[r[i]['logo_end'] for r in pairs if r[i]['ok']]
            print(i,deadlines(ts),q(ts),C(r[i].get('error') for r in pairs if not r[i]['ok']))
        good=[(a,b) for a,b in pairs if a['ok'] and b['ok']]
        delta=[b['logo_end']-a['logo_end'] for a,b in good]
        print('delta',q(delta),'wins',sum(x<0 for x in delta),'conflicts',sum(a['image']!=b['image'] or a['logo_sha']!=b['logo_sha'] for a,b in good))
    if path.name.startswith('replay'):
        source={r['meta']:(r['image'],r['logo_sha']) for r in read(folder(52)) if r.get('ok')}
        print('historical conflicts',sum((r['image'],r['logo_sha'])!=source[r['meta']] for r in users.values() if r['ok']))
        print('hint mismatch',C(r['source'] for r in rows if r['kind']=='hint' and source[r['meta']][0]!=r['image']))
if __name__=='__main__':
    for arg in sys.argv[1:]:report(Path(arg))
