import sys,json,collections,math
rows=collections.defaultdict(dict)
for line in open(sys.argv[1]):
    x=json.loads(line)
    rows[x['group'],x['i']][x['arm']]=x
for group in sorted(set(k[0] for k in rows)):
    pairs=[d for (g,i),d in rows.items() if g==group]
    print(group,len(pairs))
    def val(x):
        return x['ms'] if x['stage']=='done' else math.inf
    for a in 'AB':
        values=sorted(val(d[a]) for d in pairs if val(d[a])<math.inf)
        print(a,[sum(t<=s for t in values) for s in (500,1000,3000,10000)],
              [values[math.ceil(len(values)*p)-1] for p in (.5,.95)] if values else [],
              dict(collections.Counter((d[a]['stage'],d[a].get('error',d[a].get('status'))) for d in pairs)))
    print('B-A',sorted(round(val(d['B'])-val(d['A']),1) for d in pairs if all(val(d[a])<math.inf for a in 'AB')))
    for s in (3000,10000):
        print(s,dict(collections.Counter(''.join(a for a in 'AB' if val(d[a])<=s) or '-' for d in pairs)))
