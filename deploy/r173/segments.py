import json,sys,collections
from report import metrics
data=list(map(json.loads,open(sys.argv[1])))
res={x['key']:x for x in data if x['kind']=='result'}
events=[x for x in data if x['kind']=='event']
start=data[0]['scheduled']
seen=set()
for x in data:
    if x['kind']=='beat':
        for host in x['blocked']:
            if host not in seen:
                print(host,round(x['ts']-start),x['counts'])
                seen.add(host)
for site in ('four','flap'):
    for lo,hi in [(0,1800),(1800,3600),(3600,5400),(5400,6000),(6000,6600),(6600,7200)]:
        group=[res.get(e['key'],{}) for e in events if e['site']==site and lo<=e['ts']-start<hi]
        print(site,lo,len(group),sum('available' in x for x in group),metrics([x.get('image',{}).get('decoded') for x in group])['full'],collections.Counter(x.get('reason') for x in group if x.get('reason')))
f=[(e['ts']-start,res.get(e['key'],{})) for e in events if e['site']=='flap']
print('last available',max(t for t,x in f if 'available'in x))
print('failures',[(round(t),x.get('image',{}).get('errors')) for t,x in f if x.get('reason')=='unverified_or_missing'][:10])
print('no meta', [round(t) for t,x in f if x.get('reason')=='no_metadata'][:12])
