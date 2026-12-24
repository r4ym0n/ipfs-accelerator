import json,sys,statistics as st,math,collections
C=collections.Counter
def q(xs):
    x=sorted(xs)
    return [len(x),round(st.median(x),2),round(x[math.ceil(.95*len(x))-1],2)] if x else []
def hit(y,ms):return y['ok'] and y['logo_end']<=ms
def compare(group,rows,names):
    print(group,len(rows))
    for i in names:
        records=[r[i] for r in rows]
        print(i,[sum(hit(y,t) for y in records) for t in (500,1000,3000,10000)],q(y['logo_end'] for y in records if y['ok']),C(y['error'] for y in records if not y['ok']))
    for i,a in enumerate(names):
        for b in names[i+1:]:
            both=[(r[a],r[b]) for r in rows if r[a]['ok'] and r[b]['ok']]
            diff=[y['logo_end']-x['logo_end'] for x,y in both]
            print(a,b,'delta',q(diff),'faster',sum(x<0 for x in diff),'only500',sum(hit(r[a],500) and not hit(r[b],500) for r in rows),sum(hit(r[b],500) and not hit(r[a],500) for r in rows),'conflicts',sum(any(x[k]!=y[k] for k in ('image','metadata_sha','logo_sha')) for x,y in both))
def load(file):
    d=list(map(json.loads,open(file)))
    assert d[-1]['kind']=='end'
    e={r['token']:r for r in d if r['kind']=='chain' and r['meta']}
    p={k:{} for k in e}
    for r in d:
        if r['kind']=='user':
            assert r['arm'] not in p[r['token']]
            p[r['token']][r['arm']]=r
    assert all(set(p[k])==set(e[k]['roles']) for k in e)
    sources=[{r['token']:r for r in d if r['kind']==kind} for kind in ['pump','new','decision']]
    return d,e,p,*sources
def main(file):
    d,e,p,m,h,s=load(file)
    names=list(next(iter(e.values()))['roles'])
    print(d[0],C(r['kind'] for r in d))
    print('feed', [r for r in d if r['kind'] in ('error','pump_error','summary')])
    print('ack',C((r['role'],r['ok']) for r in d if r['kind']=='ack'))
    for src,x in [('pump',m),('board',h)]:
        leads=[(e[k]['t0']-x[k]['t0'])*1000 for k in e if k in x and (x[k].get('meta',e[k]['meta'])==e[k]['meta'])]
        print(src,'lead',q(leads),'early',sum(t>0 for t in leads))
    print('verify',C('unverified' if not p[k]['demand'].get('image') else 'ok' if p[k]['demand']['image']==h[k]['image'] else 'wrong' for k in p if k in h))
    print('decisions',C(s[k]['status'] for k in p if k in s))
    compare('all',list(p.values()),names)
    fresh=[];metas=set();imgs=set()
    for k,x in e.items():
        img=p[k]['demand'].get('image')
        if x['meta'] not in metas and img and img not in imgs:fresh.append(p[k])
        metas.add(x['meta']);imgs.add(img)
    compare('first both observed',fresh,names)
    launched=[k for k in e if k in s and s[k]['status']=='launch']
    compare('launched', [p[k] for k in launched],names)
    for k in launched:
        print('launch',round(1000*(h[k]['t0']-e[k]['t0'])),[(round(p[k][a].get('metadata_end',-1)),round(p[k][a].get('logo_end',-1)),p[k][a].get('logo_flight')) for a in names])
    for side in range(len(names)):
        rows=[p[k] for k,r in e.items() if r['roles']['assist']==side]
        print('assist physical',side,len(rows),[sum(hit(r[a],500) for r in rows) for a in names])
if __name__=='__main__':main(sys.argv[1])

