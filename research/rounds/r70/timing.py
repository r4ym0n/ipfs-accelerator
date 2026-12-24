from metrics import q,C
import sys,json
from pathlib import Path
def inspect(d):
    a=list(map(json.loads,(Path(d)/'events.jsonl').open()))
    users={(x['token'],x['arm']):x for x in a if x['kind']=='user'}
    pairs=[(users[t,'control'],w) for (t,k),w in users.items() if k=='warm']
    for step in ['metadata','logo']:
        for i in range(2):
            ok=[p[i] for p in pairs if p[i]['ok']]
            print(step,i,'read',q(x[step+'_end']-x[step+'_start'] for x in ok),'flight age',q(x[step+'_age'] for x in ok if (x.get(step+'_flight') or '').startswith('join_')))
        print('statuses',C((w.get(step+'_flight'),w.get('error')) for _,w in pairs))
    for mode in ('join_early','join_warm','local_root','start'):
        group=[(a,w) for a,w in pairs if w.get('logo_flight')==mode and w['ok'] and a['ok']]
        if group:print(mode,'total delta',q(w['logo_end']-a['logo_end'] for a,w in group))
    print('first second warm-only, control-only',sum(w['ok'] and w['logo_end']<=1000 and not(a['ok'] and a['logo_end']<=1000) for a,w in pairs),sum(a['ok'] and a['logo_end']<=1000 and not(w['ok'] and w['logo_end']<=1000) for a,w in pairs))
if __name__=='__main__':
    for d in sys.argv[1:]:
        print(d)
        inspect(d)
