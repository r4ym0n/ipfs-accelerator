import json,sys,math
from pathlib import Path
from collections import Counter
from statistics import median
rows=[json.loads(r) for r in (Path(sys.argv[1])/'events.jsonl').read_text().splitlines()]
def good(x):
    return isinstance(x['result'],dict) and x['result']['ok']
for arm in ['native','join']:
    ok=sorted(r[arm]['ms'] for r in rows if good(r[arm]))
    print(arm,len(rows),len(ok),[sum(v<x for v in ok) for x in [200,500,1000,3000,10000]],
          [ok[math.ceil(len(ok)*p)-1] for p in [.50,.95]] if ok else [])
    print(Counter(str(r[arm]['result'].get('state')) if isinstance(r[arm]['result'],dict) else 'error' for r in rows))
print('partial',[(r['bytes'],r['join']['result']['written'],r['join']['ms']) for r in rows if good(r['join']) and r['join']['result']['written']])
print('conflicts',sum(isinstance(r[a]['result'],dict) and r[a]['result']['status']==200 and not good(r[a]) for r in rows for a in ['native','join']))
paired=[r['native']['ms']-r['join']['ms'] for r in rows if good(r['native']) and good(r['join'])]
print('median saving', median(paired) if paired else None)
