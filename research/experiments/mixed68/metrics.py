from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from research_metrics import *
names=['four','eight','auto']
def report(rows,label):
    print(label,len(rows))
    for name in names:
        v=[x[name] for x in rows]
        t=[r['logo_end'] for r in v if r['ok']]
        print(name,deadlines(t),q(t),'fail',C((r.get('step'),r.get('error')) for r in v if not r['ok']),'busy',sum('busy' in (r.get('metadata_flight'),r.get('logo_flight')) for r in v))
    for n,m in [('eight','four'),('auto','four'),('auto','eight')]:
        both=[(x[n],x[m]) for x in rows if x[n]['ok'] and x[m]['ok']]
        ds=[a['logo_end']-b['logo_end'] for a,b in both]
        print(n,'-',m,q(ds),sum(x<0 for x in ds),'conflicts',sum(any(a[k]!=b[k] for k in ('metadata_sha','image','logo_sha')) for a,b in both))
def run(d):
    a=read(d)
    if a[-1]['kind']!='end':return []
    print(d.name,next(x['order'] for x in a if x['kind']=='config'))
    refs={x['token']:x for x in a if x['kind']=='pair'}
    rows={k:{'pair':v} for k,v in refs.items()}
    for x in a:
        if x['kind']!='user':continue
        r=rows[x['token']]
        assert x['arm'] not in r and r['pair']['t0']==x['t0']
        r[x['arm']]=x
    assert len(rows)==54 and all(all(n in x for n in names) for x in rows.values())
    print('historical conflicts',sum(r[n]['ok'] and (r[n]['image']!=r['pair']['expected'] or r[n]['logo_sha']!=r['pair']['sha']) for n in names for r in rows.values()))
    ids={r['expected'] for r in refs.values()}
    for name in names:
        tr=read(d,name+'/demand/trace51.jsonl')
        fin=[x for x in tr if x['stage']=='finish' and x['cid'] in ids]
        print(name,'direct',sum(r['a'] for r in fin),len(fin),'ask',sum(x['stage']=='ask' for x in tr))
        if name=='auto':
            waves=[x for x in tr if x['stage']=='window']
            print('width',C(x['b'] for x in waves),'reduced',sum(x['b']<min(8,x['d']) for x in waves),'max outstanding',max(x['a']+x['b'] for x in waves))
    values=list(rows.values())
    report(values,'all')
    return values
if __name__=='__main__':
    batches=[run(Path(p)) for p in (ROOT/'runs/logs/r67-68.log').read_text().splitlines() if Path(p).is_dir()]
    allrows=sum(batches,[])
    if len(allrows)==108:
        assert {x['pair']['expected'] for x in batches[0]}=={x['pair']['expected'] for x in batches[1]}
        report(allrows,'combined')
        for big in (False,True):
            report([r for r in allrows if (r['pair']['size']>1048576)==big],'big' if big else 'small')
        for heavy in (False,True):
            report([r for r in allrows if (r['pair']['wave']%2==0)==heavy],'3 large' if heavy else '1 large')
