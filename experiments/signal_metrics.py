from research_metrics import *
def http55():
    rows=read(folder(55))
    for host in sorted({x['host'] for x in rows}):
        a=[x for x in rows if x['host']==host]
        print(host,len(a),C(x.get('status',x.get('err')) for x in a),'mismatch',sum(x.get('status')==200 and not x['ok'] for x in a))
        arms={}
        for mode in ('fresh','keep'):
            u=[x for x in a if x['mode']==mode]
            arms[mode]={x['idx']:x for x in u if x['ok']}
            print(mode,len(u),'reuse',sum(x['reused'] for x in u),'ok',len(arms[mode]),'total',q(x['ms'] for x in u if x['ok']),'connect',q(x['connect'] for x in u if x['ok']),'headers',q(x['headers'] for x in u if x['ok']))
        k,f=arms['keep'],arms['fresh']
        keys=[i for i in k if i in f and k[i]['reused']]
        for pos in [0,1,None]:
            ds=[k[i]['ms']-f[i]['ms'] for i in keys if pos is None or k[i]['position']==pos]
            print(pos,'delta',q(ds),'wins',sum(x<0 for x in ds))
def sources(n):
    a=read(folder(n));b=read(folder(52))
    if n==57:
        print('counts',next((x['counts'] for x in a if x['kind']=='counts'),{}))
        lo=next(x['at'] for x in a if x.get('host')=='prod-v2.nats.realtime.pump.fun')
        hi=a[-1]['at'];name='observed_mint'
    else:
        lo=next(x['at'] for x in a if x.get('kind')=='connected')
        hi=next((x['at'] for x in a if x['kind']=='stopped'),a[-1]['at']);name='ws'
    print(n,'window',round(hi-lo,1),'gaps',sum(lo<=x['at']<=hi and x['kind']=='gap' for x in b))
    chain={x['token']:x for x in b if x['kind']=='chain' and lo<=x['t0']<=hi}
    users={x['token']:x for x in b if x['kind']=='user' and x['ok'] and x['token'] in chain}
    sig={}
    for x in a:
        if x['kind']==name and lo<=x['t0']<=hi:sig.setdefault(x['token'],x)
    matches=chain.keys()&sig.keys()
    print('chain',len(chain),'loaded',len(users),'signals',len(sig),'overlap',len(matches))
    ds=[1000*(sig[k]['t0']-chain[k]['t0']) for k in matches]
    print('signal-chain',q(ds),'ahead',sum(x<0 for x in ds))
    print('within first 5s',sum(0<=x<=5000 for x in ds))
    if n==57:
        roots={c for x in a if x['kind']=='stream' for c in x['roots']}
        print('stream roots',len(roots),'match',sum(u['image'] in roots for u in users.values()))
        return
    u={x['token']:x for x in a if x['kind']=='user'}
    same={k for k in matches if k in u and chain[k]['meta'] and sig[k]['meta']==chain[k]['meta']}
    print('same metadata',len(same),'early',sum(sig[k]['t0']<chain[k]['t0'] for k in same))
    for stage in ['metadata_first','metadata_end','logo_start','logo_end']:
        ds=[(u[k]['t0']-chain[k]['t0'])*1000+u[k][stage] for k in same if stage in u[k]]
        print(stage,q(ds),sum(x<0 for x in ds))
    both=[k for k in same if k in users and u[k]['ok']]
    print('paired',len(both),'conflicts',sum(any(users[k][f]!=u[k][f] for f in ('metadata_sha','image','logo_sha')) for k in both))
    delta=[(u[k]['t0']-users[k]['t0'])*1000+u[k]['logo_end']-users[k]['logo_end'] for k in both]
    print('delta',q(delta),'wins',sum(x<0 for x in delta))
if __name__=='__main__':
    http55()
    for n in [56,57]:sources(n)
