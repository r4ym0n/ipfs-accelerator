import json,sys,math,statistics as st
from collections import Counter
def q(xs):
    xs=sorted(xs)
    return [len(xs),round(st.median(xs),2),round(xs[math.ceil(.95*len(xs))-1],2)] if xs else []
def group(name,p):
    print(name,len(p))
    for i in (0,1):
        rs=[x[i] for x in p]
        ts=[r['logo_end'] for r in rs if r['ok']]
        print(i,[sum(t<=n for t in ts) for n in [500,1000,3000,10000]],q(ts),Counter(x.get('error') for x in rs if not x['ok']))
    both=[(a,b) for a,b in p if a['ok'] and b['ok']]
    print('conflicts',sum(any(a[key]!=b[key] for key in ['metadata_sha','image','logo_sha']) for a,b in both))
    for key in ['metadata_end','logo_end']:
        d=[b[key]-a[key] for a,b in both]
        print(key,q(d),sum(x<0 for x in d))
    print('500ms',Counter(tuple(y['ok'] and y['logo_end']<=500 for y in x) for x in p))
def stats(file):
    d=list(map(json.loads,open(file)))
    print(file,d[0],Counter(x['kind'] for x in d))
    assert d[-1]['kind']=='end'
    u={(r['token'],r['arm']):r for r in d if r['kind']=='user'}
    h={};events={};seen=set();fresh=[];first=[];metas=set()
    for r in d:
        if r['kind']=='hint':h.setdefault((r['token'],r['meta']),r)
        if r['kind']=='chain' and r['meta']:
            k=r['token']
            a,b=events[k]=u[k,'control'],u[k,'light']
            img=a.get('image') or b.get('image')
            if r['meta'] not in metas:
                first.append((a,b))
                if img and img not in seen:fresh.append((a,b))
            metas.add(r['meta'])
            if img:seen.add(img)
    leads={k:(a['t0']-h[k,a['meta']]['t0'])*1000 for k,(a,b) in events.items() if (k,a['meta']) in h}
    print('hint states',Counter(x['state'] for x in d if x['kind']=='hint'),'acks',Counter(x['ok'] for x in d if x['kind']=='ack'))
    print('lead',q(leads.values()),[sum(t>n for t in leads.values()) for n in [0,100,200,350]])
    print('metadata',Counter(b.get('metadata_flight') for a,b in events.values()),'logo',Counter(b.get('logo_flight') for a,b in events.values()))
    group('all',list(events.values()))
    group('first root',first)
    group('first both observed',fresh)
    group('early',[events[k] for k,t in leads.items() if t>0])
    for i in [0,1]:group('side'+str(i),[events[x['token']] for x in d if x['kind']=='chain' and x.get('side')==i])
for f in sys.argv[1:]:stats(f)
