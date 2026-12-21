import json
def load(path):
    d=list(map(json.loads,open(path)))
    assert d[-1]['kind']=='end'
    u={(r['token'],r['arm']):r for r in d if r['kind']=='user'}
    p={r['token']:(u[r['token'],'control'],u[r['token'],'light']) for r in d if r['kind']=='chain' and r['meta']}
    h={}
    for x in d:
        if x['kind']=='hint' and x['token'] in p:
            a=p[x['token']][0]
            if a['meta']==x['meta']:
                h.setdefault(x['token'],dict(t0=x['t0'],why='launch' if x['t0']<a['t0'] else 'late'))
    return d,p,h
