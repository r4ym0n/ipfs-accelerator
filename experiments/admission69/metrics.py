from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from research_metrics import *
def metrics(label,rows):
    print(label,len(rows))
    for i in [0,1]:
        t=[p[i]['logo_end'] for p in rows if p[i]['ok']]
        print(i,deadlines(t),q(t),C((r[i].get('step'),r[i].get('error')) for r in rows if not r[i]['ok']))
    ok=[(x,y) for x,y,_ in rows if x['ok'] and y['ok']]
    ds=[b['logo_end']-a['logo_end'] for a,b in ok]
    print('delta',q(ds),'wins',sum(t<0 for t in ds),'conflicts',sum(any(x[k]!=y[k] for k in ('metadata_sha','image','logo_sha')) for x,y in ok))
    print('exclusive',C((a['ok'],b['ok']) for a,b,_ in rows))
def run(d):
    rows=read(d)
    assert rows[-1]['kind']=='end'
    data={r['token']:r for r in rows if r['kind']=='pair'}
    users={(r['token'],r['arm']):r for r in rows if r['kind']=='user'}
    assert len(data)*2==len(users)==108
    pairs=[(users[t,'base'],users[t,'queue'],r) for t,r in data.items()]
    metrics(d.name,pairs)
    print('historical conflicts',sum(x['ok'] and (x['image']!=r['expected'] or x['logo_sha']!=r['sha']) for a,b,r in pairs for x in [a,b]))
    images={x['expected']:x['token'] for x in data.values()}
    for arm in ['base','queue']:
        v=read(d,arm+'/demand/trace51.jsonl')
        print(arm,C(x['stage'] for x in v))
        for s in ('saturated','resumed','expired','finish'):
            k=[x for x in v if x['stage']==s and x['cid'] in images]
            print(s,len(k),'read',sum(users[images[x['cid']],arm]['ok'] for x in k),'ms',q(x['us']/1000 for x in k))
    return pairs
if __name__=='__main__':
    allrows=[]
    for p in (ROOT/'runs/logs/r69.log').read_text().splitlines():
        if read(Path(p))[-1]['kind']=='end':allrows.extend(run(Path(p)))
    if len(allrows)==108:
        metrics('combined',allrows)
        for b in (False,True):metrics('big' if b else 'small',[r for r in allrows if (r[2]['size']>1048576)==b])
