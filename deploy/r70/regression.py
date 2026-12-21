import sys,json
from pathlib import Path
from metrics import q,C
pairs=[]
for d in sys.argv[1:]:
    v={(x['token'],x['arm']):x for x in map(json.loads,(Path(d)/'events.jsonl').open()) if x['kind']=='user'}
    pairs.extend([(a,v[t,'warm']) for (t,k),a in v.items() if k=='control'])
slow=[(a,b) for a,b in pairs if a['ok'] and a['logo_end']<=500 and b['ok'] and b['logo_end']>500]
print('miss 500',len(slow),C((b['metadata_flight'],b['logo_flight']) for a,b in slow))
for k in ['metadata_end','logo_end']:
    print(k,q(b[k]-a[k] for a,b in slow))
ds=[(b['logo_end']-b['logo_start'])-(a['logo_end']-a['logo_start']) for a,b in slow]
print('image GET',q(ds),'larger penalty in metadata',sum(b['metadata_end']-a['metadata_end']>d for (a,b),d in zip(slow,ds)))
print('rescued',[(a.get('step'),round(b['logo_end']),b['metadata_flight'],b['logo_flight']) for a,b in pairs if not a['ok'] and b['ok']])
