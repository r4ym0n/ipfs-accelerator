"""Local isolated Kubo or paired region replay with a fixed Unix start time."""
import contextlib,os,json,sys,time,tempfile
from pathlib import Path
from research_metrics import ROOT,folder,read,q,deadlines
manifest=ROOT/'docs/results/r59-input.json'
def prepare():
    samples=[]
    for x in read(folder(51)):
        if x.get('ok') and x['image'] not in {r['image'] for r in samples}:
            samples.append({k:x[k] for k in ('meta','image','metadata_sha','logo_sha')})
        if len(samples)==20:break
    assert len(samples)==20
    with manifest.open('x') as f:json.dump(samples,f,indent=2)
def replay(start):
    from live_compare import nodes
    from ws_user import user
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1')
    samples=json.loads(manifest.read_text())
    d=Path(tempfile.mkdtemp(prefix='region59-',dir=ROOT/'runs'));print(d,flush=True)
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        def log(**r):print(json.dumps(dict(at=time.time(),**r)),file=f,flush=True)
        arm=nodes(stack,d,log,['demand'])['demand'][0]
        if start and time.time()>start:raise RuntimeError('missed scheduled start')
        for i,r in enumerate(samples):
            if start:time.sleep(max(0,start+i*12-time.time()))
            user('region',arm.ipfs_gateway,dict(token=str(i),meta=r['meta'],t0=time.time()),log,detail=True)
        log(kind='end',start=start)
def report(d):
    samples=json.loads(manifest.read_text())
    rows=[x for x in read(Path(d)) if x['kind']=='user']
    assert [x['token'] for x in rows]==list(map(str,range(len(samples))))
    ok={};conflicts=0
    for i,x in enumerate(rows):
        if not x['ok']:continue
        if any(x.get(k)!=v for k,v in samples[i].items()):conflicts+=1;continue
        ok[i]=x['logo_end']
    print(len(rows),deadlines(list(ok.values())),q(ok.values()),'conflicts',conflicts)
    return rows,ok
if __name__=='__main__':
    if sys.argv[1]=='prepare':prepare()
    elif sys.argv[1]=='run':replay(int(sys.argv[2]))
    elif sys.argv[1]=='report':
        rows,a=report(sys.argv[2])
        if len(sys.argv)>3:
            other,b=report(sys.argv[3])
            print('skew ms',q(abs(x['t0']-y['t0'])*1000 for x,y in zip(rows,other)))
            print('second-first',q(b[i]-a[i] for i in a.keys()&b.keys()))
