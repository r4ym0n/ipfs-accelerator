from research_metrics import *
def check(d):
    rows=read(d)
    assert rows[-1]['kind']=='end'
    print(d.name,C(x['kind'] for x in rows))
    users={(x['token'],x['arm']):x for x in rows if x['kind']=='user'}
    chain=[x for x in rows if x['kind']=='chain']
    if chain:print('eligible',sum(bool(x['meta']) for x in chain),'index',rows[-1]['index'])
    groups=collections.defaultdict(list)
    seen=set()
    for p in rows:
        if p['kind']!='pair':continue
        a,b=[users[p['token'],k] for k in ('sequential','direct')]
        assert a['t0']==b['t0']==p['t0'] and a['meta']==p['meta'] and b['image']==p['image']
        assert 'metadata_start' not in b
        group=p['group']+str(p['delay'])
        groups[group].append((a,b,p))
        if chain and p['image'] not in seen:groups['first'].append((a,b,p))
        seen.add(p['image'])
    assert len(users)==2*sum(x['kind']=='pair' for x in rows)
    for k,g in groups.items():
        print(k,len(g),C(p['direct'] for a,b,p in g))
        for i in (0,1):
            ts=[r[i]['logo_end'] for r in g if r[i]['ok']]
            print(i,deadlines(ts),q(ts),C(r[i].get('error') for r in g if not r[i]['ok']),'start',q(r[i]['logo_start'] for r in g if 'logo_start' in r[i]))
        both=[(a,b,p) for a,b,p in g if a['ok'] and b['ok']]
        print('wrong root',sum(a['image']!=p['image'] for a,b,p in g if a.get('image')),'paired conflict',sum(a['logo_sha']!=b['logo_sha'] for a,b,p in both),'expected conflict',sum(x['logo_sha']!=p['sha'] for a,b,p in g if 'sha' in p for x in (a,b) if x['ok']))
        ds=[b['logo_end']-a['logo_end'] for a,b,p in both]
        print('delta',q(ds),'wins',sum(x<0 for x in ds),'before parse',sum(b['logo_end']<a['logo_start'] for a,b,p in both))
        for arm in ['base','merged']:
            print(arm,q(b['logo_end']-a['logo_end'] for a,b,p in both if p['direct']==arm))
if __name__=='__main__':
    for name in sys.argv[1:]:check(Path(name))
