from pathlib import Path
import json,sys,statistics,collections
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
from accept import window,report
d=Path(sys.argv[1])
raw=list(map(json.loads,(d/'events.jsonl').open()))
hints={(r['token'],r['meta']):r for r in raw if r['kind']=='hint'}
groups=collections.defaultdict(list)
lead=[]
first=set()
for row in sorted(window(d),key=lambda x:x['event']['t0']):
    e=row['event'];m=e['meta'];t=e['t0']
    if not m:continue
    hint=hints.get((e['token'],m))
    if m not in first:groups['first_meta'].append(row)
    first.add(m)
    if hint:
        lead.append((t-hint['at'])*1000)
        for a in ['base','race']:
            r=row.get(a,{})
            if r.get('ok') and 'sha' in hint:
                assert r['logo_sha']==hint['sha'] and r['image']==hint['image']
    if not hint:key='unmatched'
    elif hint['at']>=t:key='late'
    elif hint.get('done',float('inf'))<t:key='completed'
    elif hint.get('meta_ready',float('inf'))<t:key='image_pending'
    else:key='metadata_pending'
    groups[key].append(row)
print('events',collections.Counter(r['kind'] for r in raw))
print('matched',len(lead),'early',sum(t>0 for t in lead),'median_ms',round(statistics.median(lead),2) if lead else None)
for k,v in groups.items():
    s=report(v)
    print(k,len(v),*[tuple(s[a][j] for j in ('ok','lt200','p50','success95')) for a in ('base','race')],s['faster'],s['delta50'])
