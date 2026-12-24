"""Never pool startup windows with zero neighbours into healthy experiments."""
from pathlib import Path
from summary import summary
import sys,json,statistics,collections
def audit(d):
    rows=list(map(json.loads,(d/'events.jsonl').read_text().splitlines()))
    peers=[x['peers'] for x in rows if x['kind']=='node']
    assert len(peers)==2 and any('end' in x for x in rows)
    stats=summary([d])
    print(d.name,peers,'eligible',min(peers)>0,'mints',sum(x['kind']=='chain' for x in rows))
    for a in ['base','race']:
        group=[x for x in rows if x.get('arm')==a and x['kind']=='user']
        ok=[x for x in group if x['ok']]
        print(a,stats[a],collections.Counter((x['step'],x.get('error')) for x in group if not x['ok']))
        if ok:print('stage medians',*[round(statistics.median(x[s+'_end']-x[s+'_start'] for x in ok),2) for s in ['metadata','logo']])
    print('routes',stats['routes'])
    for arm in ['base','pool']:
        trace=list(map(json.loads,(d/arm/'demand/peer.jsonl').read_text().splitlines()))
        probes={x['cid'] for x in trace if x.get('probe')}
        print(arm,'probes',sum(bool(x.get('probe')) for x in trace),'overlap',sum(x['kind']=='user' and x['arm']=='race' and (x['meta'] in probes or x.get('image') in probes) for x in rows))
if __name__=='__main__':
    for d in sys.argv[1:]:audit(Path(d))
