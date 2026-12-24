from compare import *
def calc(paths):
    common=[]
    for d in paths:
        a=[]
        for name in ['base','third']:
            t=read(d/name/'demand/peer.jsonl')
            ask=defaultdict(list)
            for r in t:
                if r.get('sent') and r['peer'].startswith('12D3KooWN6'):
                    times=[x['at']-r['at'] for x in t if x.get('in')==r['cid'] and x['conn']==r['conn'] and x['peer']==r['peer'] and x['at']>=r['at']]
                    if len(times)==1:ask[r['cid']].append(times[0]/1000)
            a.append({k:v[0] for k,v in ask.items() if len(v)==1})
        b,q=a
        v=[q[k]-b[k] for k in q.keys()&b.keys()]
        common.extend(v)
        print(d.name,len(v),sum(x<0 for x in v),pct(v))
    print('joint',len(common),sum(x<0 for x in common),pct(common))
calc(list(map(Path,sys.argv[1:])))
