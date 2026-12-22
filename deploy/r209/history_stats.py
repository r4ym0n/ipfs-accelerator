from collections import Counter
import json,csv,statistics,math
rows=[json.loads(l) for l in open('history.log')]
sample=[r for r in rows if r['label']=='first']
def stats(values):
 v=sorted(values)
 return dict(n=len(v),within=[sum(t<=d for t in v) for d in [500,1000,3000,5000,10000]],p50=statistics.median(v),p95=v[math.ceil(.95*len(v))-1]) if v else {}
result={}
for s in ['A','B','hit']:
 result[s]=dict(times=stats([r[s]['ms'] for r in sample if 'ms' in r[s]]),kinds=Counter(r[s].get('kind') or r[s].get('error','-') for r in sample),winners=Counter(r[s].get('winner','-') for r in sample))
d=[r['A']['ms']-r['B']['ms'] for r in sample if 'ms' in r['A'] and 'ms' in r['B']]
result.update(n=len(sample),paired=len(d),wins=sum(x>0 for x in d),saved=statistics.median(d) if d else None,only5=Counter(''.join(k for k in 'AB' if r[k].get('ms',1e9)<=5000) or 'none' for r in sample))
result['gold']=[r for r in rows if r['label']=='first-gold']
print(json.dumps(result))
with open('history.csv','w',encoding='utf-8-sig') as f:
 w=csv.writer(f)
 keys=['ms','size','fmt','kind','winner','flight','error']
 w.writerow(['label','cid']+[s+'_'+k for s in ['A','B','hit'] for k in keys])
 for r in rows:w.writerow([r['label'],r['cid']]+[r[s].get(k) for s in ['A','B','hit'] for k in keys])
