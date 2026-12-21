import json,csv,sys,collections
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r125'))
from join import mh
def score(ads,csvfile):
    pages=[x for x in map(json.loads,Path(ads).read_text().splitlines()) if x['kind']=='page']
    seen={}
    for r in pages:
        for i,h in enumerate(r['mh']):seen.setdefault(h,(i,len(r['mh'])))
    with open(csvfile) as f:rows=list(csv.DictReader(f))
    for name,fn in [('all',lambda i,n:True),('first40',lambda i,n:i<40),('first10',lambda i,n:i<10),('small',lambda i,n:n<=32)]:
        keys={h for h,(i,n) in seen.items() if fn(i,n)}
        print(name,len(keys),round(len(keys)/len(seen),4),end=' ')
        for kind in ('meta','image'):
            first={}
            for r in rows:
                if r['role']==kind:first.setdefault(mh(r['cid']),r)
            hits=[r for h,r in first.items() if h in keys]
            print(kind,len(hits),sum(float(r['vs_pump'] or 0)>0 for r in hits),end=' ')
        print()
    pairs=collections.defaultdict(dict)
    for r in rows:
        if r['found']=='True':pairs[r['mint']][r['role']]=r
    both=[(r['meta'],r['image']) for r in pairs.values() if len(r)==2]
    print('both/same page/within 4',len(both),sum(a['ad']==b['ad'] and a['page']==b['page'] for a,b in both),sum(a['ad']==b['ad'] and a['page']==b['page'] and abs(int(a['order'])-int(b['order']))<=4 for a,b in both))
if __name__=='__main__':score(*sys.argv[1:3])
