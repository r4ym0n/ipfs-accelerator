"""Separate missing direct attempts and failures from missing response headers."""
from metrics import *
def audit(d):
    a=read(d)
    assert a[-1]['kind']=='end'
    refs={r['token']:r for r in a if r['kind']=='pair'}
    print(d.name)
    for name in names:
        tr=read(d,name+'/demand/trace51.jsonl')
        done={r['cid']:r for r in tr if r['stage']=='finish'}
        states=C()
        for x in a:
            if x.get('arm')!=name:continue
            root=refs[x['token']]['expected']
            state='missing' if root not in done else 'ok' if done[root]['a'] else 'failed'
            states[state,'read' if x['ok'] else 'timeout']+=1
        print(name,states)
def consistency(ds):
    for n,m in [('eight','four'),('auto','four'),('auto','eight')]:
        for limit in [1000,3000,10000]:
            result=C()
            for d in ds:
                a=read(d)
                u={(r['token'],r['arm']):r for r in a if r['kind']=='user'}
                for x in a:
                    if x['kind']=='pair':
                        result[tuple(int(u[x['token'],k]['ok'] and u[x['token'],k]['logo_end']<=limit) for k in (n,m))]+=1
            print(n,m,limit,result)
if __name__=='__main__':
    ds=[Path(s) for s in (ROOT/'runs/logs/r67-68.log').read_text().splitlines()]
    for d in ds:audit(d)
    consistency(ds)

def pressure(d):
    # User-side dispatch timestamp only, before Kubo calls the accelerator.
    a=read(d)
    refs={r['token']:r for r in a if r['kind']=='pair'}
    for name in names:
        tr=read(d,name+'/demand/trace51.jsonl')
        done={r['cid']:r for r in tr if r['stage']=='finish'}
        counts=C()
        for r in a:
            if r.get('arm')!=name or 'logo_start' not in r:continue
            t=(r['t0']+r['logo_start']/1000)*1e6
            live=[c for c,x in done.items() if x['start']<=t<x['start']+x['us']]
            image=refs[r['token']]['expected']
            counts['full' if len(live)>=6 else 'free',image in done,r['ok']]+=1
        print(d.name,name,counts)
if __name__=='__main__':
    for d in ds:pressure(d)
