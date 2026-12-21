import sys,json,math,statistics as st
from pathlib import Path
from collections import Counter
def load(p):return list(map(json.loads,p.read_text().splitlines()))
def pct(xs):
    return [round(st.median(xs),1),round(sorted(xs)[math.ceil(len(xs)*.95)-1],1)] if xs else []
def report(d):
    events=load(d/'events.jsonl')
    chain={x['token']:x for x in events if x['kind']=='chain'}
    keys={k for k,r in chain.items() if r['meta']}
    arms=['base','retry'] if d.name.startswith('ab') else ['single','later']
    print(d,len(chain),len(keys),[r['peers'] for r in events if r['kind']=='node'])
    data={}
    for arm in arms:
        a=data[arm]={x['token']:x for x in events if x['kind']=='user' and x['arm']==arm}
        assert set(a)==keys
        times=[x['logo_end'] for x in a.values() if x['ok']]
        print(arm,[sum(v<=t for v in times) for t in (500,1000,3000,10000)],pct(times),Counter(x['error'] for x in a.values() if not x['ok']))
        for step in ('metadata','logo'):
            print(step,Counter(x.get(step+'_flight') for x in a.values()),'ttfb',pct([x[step+'_first']-x[step+'_start'] for x in a.values() if step+'_first' in x]))
        if arm=='later':continue
        rows=load(d/arm/'demand/peer.jsonl')
        for peer in sorted(set(x['peer'] for x in rows)):
            p=[x for x in rows if x['peer']==peer]
            print(peer[:6],len(p),Counter(x['result'] for x in p),pct([x['us']/1000 for x in p if x['result']=='block']))
        retried={x['cid'] for x in rows if x['attempt']}
        print('retry blocks',len(retried),'extra asks',sum(bool(x['attempt']) for x in rows))
        for cid in sorted(retried):
            subset=sorted([x for x in rows if x['cid']==cid],key=lambda x:x['at'])
            print(cid[:13],[(x['attempt'],x['result'],round((x['at']-subset[0]['at']+x['us'])/1000)) for x in subset])
            for k,x in a.items():
                if cid in (x.get('image'),x['meta']):print('root',k[:8],('meta' if cid==x['meta'] else 'image'),[round(data[b][k]['total']) for b in data])
    a,b=data.values()
    pairs=[(a[k],b[k]) for k in keys if a[k]['ok'] and b[k]['ok']]
    print('paired',len(pairs),'conflicts',sum(any(x[f]!=y[f] for f in ('metadata_sha','image','logo_sha')) for x,y in pairs))
    print('faster',sum(x['logo_end']>y['logo_end'] for x,y in pairs),'saved',pct([x['logo_end']-y['logo_end'] for x,y in pairs]))
    if 'later' in arms:
        print('delay',pct([(y['t0']-x['t0'])*1000 for x,y in pairs]))
        for step in ('metadata','logo'):
            joined=[(x,y) for x,y in pairs if y.get(step+'_flight')=='join_demand']
            print('joined',step,len(joined),'written',sum(y[step+'_written']>0 for x,y in joined),'first vs later',*[pct([pair[j][step+'_end']-pair[j][step+'_start'] for pair in joined]) for j in (0,1)],'finish gap',pct([(y['t0']-x['t0'])*1000+y[step+'_end']-x[step+'_end'] for x,y in joined]))
if __name__=='__main__':
    for d in sys.argv[1:]:report(Path(d))
