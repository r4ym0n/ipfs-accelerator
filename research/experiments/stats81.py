import sys,json,statistics,collections
d=list(map(json.loads,open(sys.argv[1])))
print(d[0],d[-1]['kind'],collections.Counter(x['kind'] for x in d))
print([x for x in d if x['kind'] in ('summary','error')])
chain={x['token'] for x in d if x['kind']=='chain'}
u={x['token']:x for x in d if x['kind']=='user' and x['ok']}
print('verified users',len(u),'unique chain',len(chain))
for kind in ['old','new']:
 first={}
 for x in d:
  if x['kind']==kind:first.setdefault(x['token'],x)
 good={k for k,x in first.items() if k in u and x['image']==u[k]['image']}
 print(kind,'unique',len(first),'overlap',len(first.keys()&u.keys()),'correct',len(good),'wrong',len(first.keys()&u.keys())-len(good))
 print('path',collections.Counter(first[k].get('path') for k in good))
 for end in ('t0','metadata_end','logo_end'):
  ts=[1000*(first[k]['t0']-u[k]['t0'])-(0 if end=='t0' else u[k][end]) for k in good]
  print(end,'earlier',sum(t<0 for t in ts),'delta p50 ms',round(statistics.median(ts),2) if ts else None)

