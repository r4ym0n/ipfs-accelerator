from research_metrics import *
def cohort():
    live=read(folder(52))
    cfg=next(r for r in live if r['kind']=='cohort')
    records={}
    for d in [ROOT/'runs'/p for p in cfg['files']]+[folder(52)]:
        rows=read(d)
        ok={}
        for r in rows:
            if r['kind']=='user' and r.get('ok') and r.get('logo_sha'):
                ok.setdefault((r['token'],r.get('meta')),r)
        for r in rows:
            if r['kind'] not in ('chain','request') or not all(r.get(k) for k in ('token','slot','tx')):continue
            t=r['token']
            if t not in records or records[t][0]>r['t0']:
                records[t]=(r['t0'],r.get('meta'),ok.get((t,r.get('meta'))))
    print('unique',len(records),'roots',sum(bool(v[1]) for v in records.values()),len({v[1] for v in records.values() if v[1]}))
    print('live',C(r['kind'] for r in live))
    v=[x for x in live if x['kind']=='user']
    print('eligible',sum(bool(x.get('meta')) for x in v),'errors',C((r.get('step'),r.get('error')) for r in v if not r['ok']))
    s=[x['logo_end'] for x in v if x['ok']]
    print('deadlines',deadlines(s),q(s))
    for name,items in [('all',sorted(records.values())),('live',sorted((x['t0'],x['meta'],x) for x in v if x['ok']))]:
        prev={};lags=[];sha=collections.defaultdict(set);data=[]
        for t,_,x in items:
            if not x:continue
            data.append(x)
            cid=x['image']
            if cid in prev:lags.append(t-prev[cid])
            prev[cid]=t
            sha[x['logo_sha']].add(cid)
        print(name,len(data),'unique images',len(prev),'unique hashes',len(sha),'multiCID',sum(len(a)>1 for a in sha.values()),'reuse',len(lags),[sum(t<=k for t in lags) for k in [60,3600,86400]],'bytes',q(x['logo_bytes'] for x in data),'large',sum(x['logo_bytes']>262144 for x in data))
if __name__=='__main__':cohort()
