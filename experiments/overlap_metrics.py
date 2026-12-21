import sys,json
from ws_metrics import dist
from collections import Counter
for path in sys.argv[1:]:
    rows=list(map(json.loads,open(path)))
    a=[x for x in rows if x['kind']=='replay']
    assert rows[-1]['kind']=='end' and rows[-1]['n']==len(a)==len({x['cid'] for x in a})
    print(path,'n',len(a),'offline',sum(x['offline'] for x in a),'multi',sum(x['warm'].get('blocks',0)>1 for x in a))
    for k in ['merged','second','cold','other_second']:
        data=[x[k] for x in a if k in x]
        if not data:continue
        print(k,Counter(r.get('state') for r in data),'verified',sum(r['ok'] for r in data),
              'ms',dist(r['ms'] for r in data if r['ok'] and r['ms']<=10000),
              'deadlines',[sum(r['ok'] and r['ms']<=t for r in data) for t in (500,1000,3000,10000)],
              'started with blocks',sum(r.get('written',0)>0 and r.get('state')=='join_warm' for r in data))
    for k,l in [('merged','cold'),('second','other_second')]:
        if l not in a[0]:continue
        diff=[x[l]['ms']-x[k]['ms'] for x in a if all(x[q]['ok'] and x[q]['ms']<=10000 for q in [k,l])]
        print(k,'both finished within 10s, paired delta',dist(diff),'wins',sum(d>0 for d in diff),
              'start skew',dist(abs(x[k]['start_ms']-x[l]['start_ms']) for x in a))
