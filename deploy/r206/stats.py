"""Summarize only complete JSON lines. Client timer starts after the assigned delay."""
import csv,json,statistics,math
from collections import Counter
from pathlib import Path
def logs(fn):
    rows=[]
    for line in Path(fn).read_text().splitlines(keepends=True):
        if line.startswith('{') and line.endswith('\n'):
            rows.append(json.loads(line))
    return rows
def stats(vals):
    v=sorted(vals)
    if not v:return dict(n=0)
    return dict(n=len(v),p50=round(statistics.median(v),2),p95=round(v[math.ceil(.95*len(v))-1],2),
                within=[sum(t<=d for t in v) for d in (200,500,1000,3000,5000,10000)])
def profile(rs):
    out=dict(n=len(rs),distinct_meta=len(set(r['cid'] for r in rs)),images=len({r[s]['image'] for r in rs for s in 'AB' if r[s].get('image')}))
    for s in 'AB':
        done=[r for r in rs if 'ms' in r[s]]
        out[s]=dict(wait=stats([r[s]['ms'] for r in done]),
                    event=stats([r[s]['ms']+r['offset'] for r in done]),
                    meta=stats([r[s]['meta_ms'] for r in rs if 'meta_ms' in r[s]]),
                    image=stats([r[s]['ms']-r[s]['meta_ms'] for r in done]),
                    errors=Counter(r[s]['stage']+'_'+r[s]['error'] for r in rs if 'error' in r[s]))
    eq=[r for r in rs if all(r[s].get('sha') for s in 'AB')]
    out['compared']=len(eq)
    out['mismatch']=sum((r['A']['sha'],r['A']['image'])!=(r['B']['sha'],r['B']['image']) for r in eq)
    paired=[r for r in eq if all('ms' in r[s] for s in 'AB')]
    diff=[r['A']['ms']-r['B']['ms'] for r in paired]
    out['paired']=len(diff)
    out['b_wins']=sum(x>0 for x in diff)
    out['saved']=round(statistics.median(diff),2) if diff else None
    out['bytes']=[sum(r[s]['size'] for r in paired) for s in 'AB']
    out['by5']=Counter(''.join(s for s in 'AB' if r[s].get('ms',1e9)<=5000) or 'none' for r in rs)
    out['sources']={k:Counter(r['B'].get(k,'missing') for r in rs) for k in ('meta_flight','flight','meta_source','source')}
    return out

all_rows=logs('pairs.log')
pairs=sorted([r for r in all_rows if r.get('event')=='pair'],key=lambda r:r['seq'])
feeds=[r for r in all_rows if r.get('event')=='logo_feed']
jobs=logs('server.log')
hdr=[r for r in jobs if r['event']=='pin_headers']
races=[r for r in jobs if r['event'] in ('metadata','logo')]
blocked={r['cid'] for r in races if r['errors'].get('pinata')=='budget'}
out=dict(start=all_rows[0] if all_rows else {},stop=next((r for r in all_rows if 'active' in r),None),total=profile(pairs))
out['groups']={str(g):profile([r for r in pairs if r['gap']==g]) for g in (0,500,1000)}
out['offered']=sum(r['offered'] for r in pairs)
out['feed']=Counter(x['status'] for x in feeds)
out['attempts']=Counter(x['event'] for x in races if x['pin_attempt'])
out['skipped_cost']=Counter(x['event'] for x in races if not x['pin_attempt'])
out['budget']=Counter(x['event'] for x in races if x['errors'].get('pinata')=='budget')
out['errors']=Counter(e for r in races for e in r['errors'].values())
out['connections']=Counter(x.get('reused') for x in hdr)
out['headers']=stats([x['ms'] for x in hdr])
out['budget_related']=profile([r for r in pairs if r['cid'] in blocked or r['B'].get('image') in blocked])
out['first_cid']=profile(list({r['cid']:r for r in reversed(pairs)}.values()))
first=[]
images=set()
for r in pairs:
    image=r['A'].get('image') or r['B'].get('image')
    if image and image not in images:
        first.append(r)
        images.add(image)
out['first_image']=profile(first)
out['first_image_groups']={str(g):profile([r for r in first if r['gap']==g]) for g in (0,500,1000)}
out['max_lag']=max([round(r['offset']-r['gap'],2) for r in pairs],default=None)
print(json.dumps(out,indent=2))
with open('pairs.csv','w',encoding='utf-8-sig') as f:
    w=csv.writer(f)
    keys=['meta_ms','ms','event_ms','image','meta_source','source','meta_flight','flight','size','error']
    w.writerow(['seq','cid','gap','actual_ms','offered']+[s+'_'+k for s in 'AB' for k in keys])
    for r in pairs:
        vals=[r[k] for k in ('seq','cid','gap','offset','offered')]
        for s in 'AB':
            item=r[s].copy()
            if 'ms' in item:item['event_ms']=round(r['offset']+item['ms'],2)
            vals.extend(item.get(k) for k in keys)
        w.writerow(vals)
