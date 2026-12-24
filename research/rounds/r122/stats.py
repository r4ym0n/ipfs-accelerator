import sys,json,statistics,math,collections
rows=list(map(json.loads,open(sys.argv[1])))
summary=rows.pop()
assert summary['count']==len(rows)
groups=[{v['arm']:v for v in pair} for pair in rows]
print(summary,collections.Counter((x['arm'],x.get('verified'),x.get('status'),x.get('error')) for g in groups for x in g.values()))
for g in groups: assert g['pool']['cid']==g['new']['cid']
for flag in (False,True):
 good=[(g['new'],g['pool']) for g in groups if all(v.get('verified') for v in g.values()) and (not flag or g['pool']['reused'])]
 if not good:continue
 print('reuse only',flag,len(good))
 for arm,rs in zip(('new','pool'),zip(*good)):
    for key in ['connect','headers','end','postconnect']:
        v=sorted(r[key] if key in r else r['headers']-r['connect'] for r in rs)
        print(arm,key,round(statistics.median(v),2),round(v[math.ceil(.95*len(v))-1],2),sum(x<200 for x in v))
 print('delta',statistics.median(b['end']-a['end'] for a,b in good),sum(b['end']<a['end'] for a,b in good))
