from stats import *
def audit(d):
    ev=read(d/'events.jsonl')
    swapped={r['token']:r['swap'] for r in ev if r['kind']=='swap'}
    sizes=Counter()
    waits=defaultdict(list)
    for p in d.glob('*/demand/peer.jsonl'):
        arm=p.parents[1].name
        trace=read(p)
        puts=defaultdict(list)
        starts={}
        for r in sorted(trace,key=lambda x:x['at']):
            if 'put' in r:puts[r['root']].append(r)
            else:starts.setdefault(r['cid'],r['at'])
        sizes.update(len(x) for x in puts.values())
        for row in ev:
            if row['kind']!='user' or row['arm']=='later' or not row.get('image'):continue
            if (arm!=row['arm'])!=swapped.get(row['token'],False):continue
            parts=[x for x in puts[row['image']] if x['put']!=row['image']]
            if len(parts)<5:continue
            fifth=sorted(starts[x['put']] for x in parts)[4]
            waits[row['arm']].append((fifth-parts[3]['at'])/1000)
    print(d.name,sizes,[(a,len(w),sum(x<0 for x in w),pct(w)) for a,w in waits.items()])
if __name__=='__main__':
    for d in sys.argv[1:]:audit(Path(d))
