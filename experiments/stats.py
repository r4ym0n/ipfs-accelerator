import base64,bisect,collections,csv,ipaddress,json,math,re,statistics
from pathlib import Path
def rows(name):
    return list(map(json.loads,open(name+'.jsonl')))
def dist(values):
    v=sorted(values)
    if not v:return None
    return len(v),round(statistics.median(v),2),round(v[math.ceil(.95*len(v))-1],2)
def mh(c):
    if c.startswith('Qm'):
        n=0
        for ch in c:n=n*58+'123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'.index(ch)
        b=n.to_bytes(34,'big')
    else:
        b=base64.b32decode(c[1:].upper()+'='*(-len(c[1:])%8))[2:]
    return base64.b64encode(b).decode()
def geo():
    ends=[];regions=[]
    ip=lambda a:int(ipaddress.ip_address(a))
    for a,b,cc in csv.reader(open('.lab-kubo/geo.csv')):
        ends.append(ip(b));regions.append((ip(a),cc))
    for name in ('dht','geo'):
        providers=collections.defaultdict(set);first={};countries=collections.defaultdict(set)
        timeout=0
        for line in open('.lab-kubo/'+name+'.log'):
            if line.startswith('routing'):continue
            c,p,t,*rest=line.split()
            if p=='done':
                timeout+=int('deadline' in line);continue
            first.setdefault(c,int(t))
            providers[p].add(c)
            for a in re.findall('/ip4/([0-9.]+)/',line):
                if not ipaddress.ip_address(a).is_global:continue
                i=bisect.bisect_left(ends,ip(a))
                if i<len(ends) and regions[i][0]<=ip(a):countries[p].add(regions[i][1])
        rank=sorted(providers,key=lambda p:(-len(providers[p]),p))
        print(name,dist(first.values()),timeout,len(rank),[len(set.union(*(providers[p] for p in rank[:k]))) for k in (1,3,10)],collections.Counter(tuple(sorted(countries[p])) for p in rank))
def summarize():
    images=rows('images');ipni=rows('ipni');trial=rows('results')
    print('collection',len(images),collections.Counter((x['launchpad'],x['reason']) for x in images))
    print('unique',len({r['cid'] for r in images+trial if r['cid']}))
    print('IPNI',len(ipni),collections.Counter(x['status'] for x in ipni),collections.Counter(p[:9] for x in ipni for p in x['peers']),dist(x['ms'] for x in ipni if x['peers']))
    ads={}
    for name in ('ads','direct','trialads'):
        batch=rows(name)
        print(name,len(batch),sum(len(a['mh']) for a in batch))
        for a in batch:
            for h in a['mh']:ads[h]=min(ads.get(h,float('inf')),a['seen'])
    print('ad matches',len(ads),[(r['launchpad'],round(ads[mh(r['cid'])]-r['t0'],2)) for r in images+trial if r['cid'] and mh(r['cid']) in ads])
    print('trial',len(trial),collections.Counter((x['launchpad'],x['status'],x['reason']) for x in trial))
    for group in [trial,[x for x in trial if x['cid']],[x for x in trial if x['status']!='unsupported']]:
        ok=[x for x in group if x['status']=='ok']
        durations=[x['done']-x['t0'] for x in ok]
        print(len(group),dist(durations),[sum(d<=t for d in durations) for t in (.5,1,3,10)],sum(x['car'] for x in ok),sum(x['size'] for x in ok))
        print('stages',[dist(1000*(x[end]-x[start]) for x in ok) for start,end in [('t0','resolved'),('resolved','reply'),('reply','done')]])
if __name__=='__main__':
    summarize()
    geo()

def compare():
    sets=[rows(n) for n in ('images','results','fast')]
    ads={}
    for name in ('ads','direct','trialads'):
        for a in rows(name):
            for h in a['mh']:ads[h]=min(ads.get(h,float('inf')),a['seen'])
    events={};seen={}
    for r in sorted(sum(sets,[]),key=lambda x:x['t0']):
        events.setdefault(r['tx'],r)
        if r.get('cid'):seen.setdefault(r['cid'],r)
    print('events',len(events),len(seen),collections.Counter(r['launchpad'] for r in seen.values()))
    match=[(r['launchpad'],round(ads[mh(c)]-r['t0'],2)) for c,r in seen.items() if mh(c) in ads]
    print('ads',len(ads),len(match),[x for x in match if x[1]<0])
    print('pairs')
    a,b=[{r['tx']:r for r in rr} for rr in sets[1:]]
    pairs=[(a[t],b[t]) for t in a.keys()&b.keys()]
    print(len(pairs),collections.Counter((x['status'],y['status']) for x,y in pairs))
    both=[p for p in pairs if all(x['status']=='ok' for x in p) and p[0]['cid']==p[1]['cid']]
    print('both',len(both),len({x['cid'] for x,y in both}),collections.Counter(y.get('via') for x,y in both))
    print('faster',sum(x['done']-x['t0']>y['done']-y['t0'] for x,y in both))
    for rr in (sets[1],sets[2],*[list(s) for s in zip(*both)]):
        print('outcomes',len(rr),collections.Counter((x['status'],x.get('reason')) for x in rr))
        print('resolved',sum(bool(r.get('cid')) for r in rr),collections.Counter(r['launchpad'] for r in rr if r['status']=='ok'))
        ok=[r for r in rr if r['status']=='ok']
        t=[x['done']-x['t0'] for x in ok]
        print('ok',dist(t),[sum(d<=v for d in t) for v in (.5,1,3,10)],sum(r['car']-r['size'] for r in ok),sum(r['size'] for r in ok))
        print('stages',[dist(1000*(x[end]-x[start]) for x in ok) for start,end in [('t0','resolved'),('resolved','reply'),('reply','done')]])
if __name__=='__main__':compare()
