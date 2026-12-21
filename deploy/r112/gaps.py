import statistics,sys,collections
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r111'))
from goal import window
rows=sum([window(Path(p)) for p in sys.argv[1:]],[])
print('URI',collections.Counter(x['event'].get('uri_kind','root' if x['event']['meta'] else 'unclassified') for x in rows))
for name in ['all','start','join_warm','local_root']:
    group=[x['race'] for x in rows if x.get('race',{}).get('ok') and (name=='all' or x['race'].get('metadata_flight')==name)]
    if not group:continue
    print(name,len(group),'metadata / image / total medians',*[round(statistics.median(v),1) for v in ([r['metadata_end'] for r in group],[r['logo_end']-r['metadata_end'] for r in group],[r['logo_end'] for r in group])], 'misses by stage',collections.Counter('metadata' if r['metadata_end']>=200 else 'image' for r in group if r['logo_end']>=200))
