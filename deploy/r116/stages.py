"""Observed stage budgets. Upper bound assumes instant image after metadata."""
import sys,statistics,json,collections
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
from accept import window
def stages(rows):
    s=[x for x in rows if x.get('ok')]
    if not s:return {'n':len(rows),'ok':0}
    def med(f):return round(statistics.median(map(f,s)),2)
    return dict(n=len(rows),ok=len(s),meta50=med(lambda x:x['metadata_end']),image50=med(lambda x:x['logo_end']-x['metadata_end']),total50=med(lambda x:x['logo_end']),fast=sum(x['logo_end']<200 for x in s),metadata_under200=sum(x['metadata_end']<200 for x in s),image_under200=sum(x['logo_end']-x['metadata_end']<200 for x in s))
if __name__=='__main__':
    rows=sum([window(Path(p)) for p in sys.argv[1:]],[])
    groups=collections.defaultdict(list)
    first=set()
    for r in sorted(rows,key=lambda r:r['event']['t0']):
        m=r['event']['meta']
        if not m:continue
        for arm in ['base','race']:
            a=r.get(arm,{})
            groups[arm].append(a)
            if m not in first:groups[arm+'_first'].append(a)
            if arm=='race':groups[a.get('metadata_flight') or 'unknown'].append(a)
        first.add(m)
    print(json.dumps({k:stages(v) for k,v in groups.items()}))
