from pathlib import Path
import sys,collections,statistics
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
from accept import window,stats,times
groups=collections.defaultdict(list)
misses=collections.Counter()
for path in sys.argv[1:]:
    for row in window(Path(path)):
        r=row.get('race',{})
        key=r.get('metadata_flight','HTTPS' if not row['event']['meta'] else 'other')
        groups[key].append(times(row,'race'))
        if not r.get('ok'):
            misses[r.get('step'),r.get('error'),r.get('host')]+=1
        elif times(row,'race')>=1000:
            misses[key,'over1s','metadata' if r['metadata_end']>=1000 else 'image']+=1
for k,t in groups.items():
    s=stats(t)
    print(k,s['n'],s['ok'],s['lt200'],s['p50'],s['success95'])
print(misses)
