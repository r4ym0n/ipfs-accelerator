"""Compare demand and PumpDev within identical accelerator builds."""
from pathlib import Path
import json,sys,math,statistics,collections
def q(xs):
    if not xs:return '-'
    return [round(statistics.median(xs),1),round(sorted(xs)[math.ceil(len(xs)*.95)-1],1)]
def analyse(d):
    rows=list(map(json.loads,(d/'events.jsonl').open()))
    cfg=next(x for x in rows if x['kind']=='benchmark')
    assert all(cfg[k] for k in ['pumpdev_only','demand_control','p0','hint'])
    assert rows[-1]['kind']=='end'
    assert not any(x['kind']=='warm' and x['arm']!='merged' for x in rows)
    events={x['token']:x for x in rows if x['kind']=='request'}
    ids={k for k,x in events.items() if x['meta']}
    signals={x['token']:x for x in rows if x['kind']=='signal' and x['source']=='PumpDev'}
    leads=[(events[k]['t0']-signals[k]['t0'])*1000 for k in ids&signals.keys() if signals[k]['meta']==events[k]['meta']]
    print(d.name,len(events),len(ids),'roots',len({events[k]['meta'] for k in ids}),'matched',len(leads),'ahead',sum(v>0 for v in leads),q(leads))
    arms={}
    for arm in ('cold','base','merged'):
        u={x['token']:x for x in rows if x['kind']=='user' and x['arm']==arm and x['token'] in ids}
        assert u.keys()==ids
        ok=arms[arm]={k:x for k,x in u.items() if x['ok'] and x['logo_end']<=10000}
        xs=[x['logo_end'] for x in ok.values()]
        print(arm,[sum(t<=n for t in xs) for n in (500,1000,3000,10000)],q(xs),collections.Counter(x.get('error') for x in u.values() if not x['ok']))
        if arm=='merged':
            print('flight',*[collections.Counter(x.get(role+'_flight') for x in u.values()) for role in ('metadata','logo')])
    a,b=arms['base'],arms['merged']
    first={}
    for k in sorted(ids,key=lambda k:events[k]['t0']):
        first.setdefault(events[k]['meta'],k)
    uniq=set(first.values())
    for label,subset in [('first root',uniq),('all',ids)]:
        shared=subset&a.keys()&b.keys()
        print(label,len(subset),'paired',len(shared),'delta',q([b[k]['logo_end']-a[k]['logo_end'] for k in shared]))
        print('deadline differences warm-only/demand-only',[(sum(k in b and b[k]['logo_end']<=t and (k not in a or a[k]['logo_end']>t) for k in subset),sum(k in a and a[k]['logo_end']<=t and (k not in b or b[k]['logo_end']>t) for k in subset)) for t in (500,1000,3000,10000)])
    print('age on joining image',q([x['logo_age'] for x in b.values() if (x.get('logo_flight') or '').startswith('join_')]))
    common=a.keys()&b.keys()
    delta=[b[k]['logo_end']-a[k]['logo_end'] for k in common]
    print('both',len(common),'faster',sum(x<0 for x in delta),'paired ms',q(delta),'conflicts',sum(any(a[k][f]!=b[k][f] for f in ['metadata_sha','image','logo_sha']) for k in common))
    print('only demand',len(a.keys()-b.keys()),'only prewarm',len(b.keys()-a.keys()),'429',sum(r.get('status')==429 for r in rows if r['kind']=='upstream'))
if __name__=='__main__':
    for d in sys.argv[1:]:analyse(Path(d))
