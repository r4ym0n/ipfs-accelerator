import sys,json,statistics,math
from collections import Counter
def q(v):
    x=sorted(v)
    return [len(x),round(statistics.median(x),2),round(x[math.ceil(.95*len(x))-1],2)] if x else []
def group(k,p):
    print(k,len(p))
    for i in (0,1):
        t=[row[i]['logo_end'] for row in p if row[i]['ok']]
        print(i,[sum(v<=ms for v in t) for ms in [500,1000,3000,10000]],q(t),Counter(row[i].get('error') for row in p if not row[i]['ok']))
    both=[(a,b) for a,b in p if a['ok'] and b['ok']]
    ds=[b['logo_end']-a['logo_end'] for a,b in both]
    print('delta',q(ds),'faster',sum(x<0 for x in ds),'conflicts',sum(any(a[key]!=b[key] for key in ('metadata_sha','image','logo_sha')) for a,b in both))
    print('500 ms',Counter(tuple(r['ok'] and r['logo_end']<=500 for r in row) for row in p))
def load(path):
    d=list(map(json.loads,open(path)))
    assert d[-1]['kind']=='end'
    u={(r['token'],r['arm']):r for r in d if r['kind']=='user'}
    pairs={r['token']:(u[r['token'],'control'],u[r['token'],'assist']) for r in d if r['kind']=='chain' and r['meta']}
    hints={r['token']:r for r in d if r['kind']=='candidate'}
    return d,pairs,hints
if __name__=='__main__':
    d,p,h=load(sys.argv[1])
    print(d[0],Counter(x['kind'] for x in d))
    print([r['counts'] for r in d if r['kind']=='summary'])
    print('candidates',Counter(r['why'] for r in h.values()),'acks',Counter(r['ok'] for r in d if r['kind']=='ack'))
    print('verified',Counter('unverified' if 'image' not in p[k][0] else 'match' if v['image']==p[k][0]['image'] else 'wrong' for k,v in h.items()))
    print('delay from chain',q([(v['t0']-p[k][0]['t0'])*1000 for k,v in h.items()]))
    group('all',list(p.values()))
    group('launched',[p[k] for k,x in h.items() if x['why']=='launch'])
    for side in (0,1):group('physical '+str(side),[p[x['token']] for x in d if x.get('side')==side and x['meta']])
    for k,x in h.items():
        if x['why']=='launch':
            print('launch',round((x['t0']-p[k][0]['t0'])*1000),[(round(y.get('metadata_end',-1)),round(y.get('logo_end',-1)),y.get('logo_flight'),x['image']==y.get('image')) for y in p[k]])
