from research_metrics import *
def compare(rows):
    for i in [0,1]:
        v=[pair[i] for pair in rows]
        ts=[x['logo_end'] for x in v if x['ok']]
        print(i,len(v),deadlines(ts),q(ts),'flight',C(x.get('metadata_flight') for x in v),'hot',C(x.get('metadata_hot') for x in v),'errors',C(x.get('error') for x in v if not x['ok']))
    both=[(a,b) for a,b in rows if a['ok'] and b['ok']]
    print('conflicts',sum(any(a[k]!=b[k] for k in ('image','logo_sha','metadata_sha')) for a,b in both))
    for field in ('metadata_end','logo_end'):
        ds=[b[field]-a[field] for a,b in both]
        print(field,q(ds),sum(x<0 for x in ds))
def run(n):
    data=read(folder(n))
    print(n,C(x['kind'] for x in data))
    users={(x['token'],x['arm']):x for x in data if x['kind']=='user'}
    if n==58:
        for mode in ('normal','reserve'):
            print(mode,C(x['err'] for x in data if x.get('mode')==mode))
        compare([(x,users[t,'reserve']) for (t,a),x in users.items() if a=='normal'])
        return
    p=[x for x in data if x['kind']=='pair']
    print('gateway',C((x['status'],x['reason']) for x in data if x['kind']=='gateway'),'offers',C((x['direct'],x['http']) for x in data if x['kind']=='offer'))
    print('warm',C(x['ok'] for x in data if x['kind']=='warm'))
    seen=set()
    groups=collections.defaultdict(list)
    for x in p:
        a=x['warm'];t=x['token'];c=x['meta']
        b='base' if a=='merged' else 'merged'
        if (t,a) not in users or (t,b) not in users:continue
        pair=(users[t,b],users[t,a])
        groups['all'].append(pair)
        if c:
            groups['valid'].append(pair)
            groups[a].append(pair)
            if c not in seen:groups['first'].append(pair)
            seen.add(c)
    for name,rows in groups.items():
        print(name);compare(rows)
    print('dispatch',q(x['metadata_start'] for x in users.values() if 'metadata_start' in x))
if __name__=='__main__':
    for n in (58,60):run(n)
