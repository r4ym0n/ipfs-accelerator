from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from research_metrics import *
def run(d):
    a=read(d)
    assert a[-1]['kind']=='end'
    wide=next(r['wide'] for r in a if r['kind']=='config')
    print(d.name,wide)
    refs={x['token']:x for x in a if x['kind']=='pair'}
    arms=[]
    for name in ['four','eight']:
        sub='merged' if (name=='eight')==(wide=='merged') else 'demand'
        u={x['token']:x for x in a if x.get('arm')==name}
        assert u.keys()==refs.keys() and len(u)==19
        arms.append(u)
        ok=[x for x in u.values() if x['ok']]
        ts=[x['logo_end'] for x in ok]
        print(name,deadlines(ts),q(ts),'errors',C((x.get('step'),x.get('error')) for x in u.values() if not x['ok']),'wrong',sum(x['image']!=refs[x['token']]['expected'] or x['logo_sha']!=refs[x['token']]['sha'] for x in ok))
        ids={p['expected'] for p in refs.values()}
        done=[x for x in read(d,sub+'/trace51.jsonl') if x['stage']=='finish' and x['cid'] in ids]
        print('direct',len(done),sum(x['a'] for x in done),'nblocks',C(x['d'] for x in done if x['a']),'time',q(x['us']/1000 for x in done if x['a']))
    return {r:(arms[0][r],arms[1][r]) for r in refs}
def compare(rows):
    both=[(a,b) for a,b in rows if a['ok'] and b['ok']]
    print('both',len(both),'conflicts',sum(any(a[k]!=b[k] for k in ('metadata_sha','image','logo_sha')) for a,b in both))
    for start,end in [(None,'logo_end'),('logo_start','logo_end'),('logo_start','logo_first'),('logo_first','logo_end')]:
        ds=[b[end]-a[end]-(b[start]-a[start] if start else 0) for a,b in both]
        print(start,end,q(ds),sum(x<0 for x in ds))
if __name__=='__main__':
    runs=[]
    for name in (ROOT/'runs/logs/r65.log').read_text().splitlines():
        d=Path(name)
        if not d.is_dir() or read(d)[-1]['kind']!='end':continue
        v=run(d);compare(v.values());runs.append(v)
    if len(runs)==2:
        assert runs[0].keys()==runs[1].keys()
        print('combined');compare([pair for r in runs for pair in r.values()])
        complete=[k for k in runs[0] if all(x['ok'] for r in runs for x in r[k])]
        print('same images',len(complete),'8 wins twice',sum(all(r[k][1]['logo_end']<r[k][0]['logo_end'] for r in runs) for k in complete),'4 wins twice',sum(all(r[k][1]['logo_end']>r[k][0]['logo_end'] for r in runs) for k in complete))
