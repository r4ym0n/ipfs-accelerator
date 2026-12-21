import sys,json,math
def quant(x,p):
    if not x: return None
    return sorted(x)[math.ceil(len(x)*p)-1]
for f in sys.argv[1:]:
    rows=list(map(json.loads,open(f)))
    print(f,len(rows))
    for r in rows:
        print(r['bytes'],r['probe'],r['join']['result'][0].get('state'),r['native']['ms'],r['join']['ms'])
    for k in ('native','join'):
        xs=[r[k]['ms'] for r in rows if (r[k]['result'] if k=='native' else r[k]['result'][1])=='ok']
        print(k,len(xs),quant(xs,.5),quant(xs,.95),[sum(x<t for x in xs) for t in (200,500,1000,3000,10000)])
    print('join - native',quant([r['join']['ms']-r['native']['ms'] for r in rows if r['native']['result']=='ok' and r['join']['result'][1]=='ok'],.5))
