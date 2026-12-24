from collections import Counter
from statistics import median
import json,math
def entries(path):
    return [json.loads(l) for l in open(path) if l.startswith('{')]
def stats(vals):
    vals=sorted(vals)
    if not vals:return {'ok':0}
    return dict(ok=len(vals),p50=round(median(vals),2),p95=round(vals[math.ceil(.95*len(vals))-1],2),by_deadline=[sum(v<=t for v in vals) for t in (200,500,1000,3000,5000,10000)])
def profile(rs):
    out={'events':len(rs),'distinct_meta':len(set(r['cid'] for r in rs)),'distinct_images':len(set(x['image'] for r in rs for x in (r['A'],r['B']) if x.get('image')))}
    for arm in 'AB':
        rows=[r[arm] for r in rs]
        out[arm]=dict(meta=stats([x['meta_ms'] for x in rows if 'meta_ms' in x]),full=stats([x['ms'] for x in rows if 'ms' in x]),image=stats([x['ms']-x['meta_ms'] for x in rows if 'ms' in x]),errors=Counter((x['stage']+'_'+x['error']) for x in rows if 'error' in x))
    paired=[r for r in rs if all('ms' in r[s] for s in 'AB')]
    out['mismatch']=sum(r['A']['sha']!=r['B']['sha'] or r['A']['image']!=r['B']['image'] for r in rs if 'sha' in r['A'] and 'sha' in r['B'])
    out['only']=Counter(''.join(s for s in 'AB' if 'ms' in r[s]) or 'none' for r in rs)
    out['only5']=Counter(''.join(s for s in 'AB' if r[s].get('ms',1e6)<=5000) or 'none' for r in rs)
    for stage in ('ms','meta_ms'):
        diff=[r['A'][stage]-r['B'][stage] for r in paired]
        if diff:out['diff_'+stage]=dict(b_wins=sum(d>0 for d in diff),saved=round(median(diff),2))
    out['sources']={k:Counter(r['B'].get(k) for r in rs) for k in ('meta_source','source','flight')}
    out['bytes']=[sum(r[s]['size'] for r in paired) for s in 'AB']
    return out
pairs=[r for r in entries('pairs.log') if r.get('event')=='pair']
jobs=[r for r in entries('server.log') if r.get('event')=='unified']
summary=profile(pairs)
summary['attempts']=Counter(r['event'] for r in jobs if r['pin_attempt'])
summary['errors']=Counter(e for r in jobs for e in r['errors'].values())
summary['stop']=entries('pairs.log')[-1]
print(json.dumps(summary,ensure_ascii=False))
import csv
with open('pairs.csv','w',encoding='utf-8-sig') as out:
    keys=['meta_ms','ms','image','size','error','meta_source','source','flight']
    writer=csv.writer(out)
    writer.writerow(['meta_cid']+[s+'_'+k for s in 'AB' for k in keys])
    for r in pairs:
        writer.writerow([r['cid']]+[r[s].get(k) for s in 'AB' for k in keys])
