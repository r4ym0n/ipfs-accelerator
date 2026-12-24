from pathlib import Path
import sys,statistics
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
from accept import window,report
rows=[r for p in sys.argv[1:] for r in window(Path(p)) if not r['event']['meta']]
for k in ['all','tls_started','tls_match','tls_used']:
    a=[r for r in rows if k=='all' or r.get('race',{}).get(k)]
    s=report(a)
    print(k,*[tuple(s[arm][j] for j in ('n','ok','lt200','p50','success95')) for arm in ('base','race')],s['faster'],s['delta50'])
    good=[r for r in a if all(r.get(arm,{}).get('ok') for arm in ('base','race'))]
    if good:
        for arm in ('base','race'):
            print(arm,'stage medians',*[round(statistics.median(t),2) for t in ([r[arm]['metadata_end'] for r in good],[r[arm]['logo_end']-r[arm]['metadata_end'] for r in good])])
