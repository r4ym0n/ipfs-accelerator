import os,sys,json,contextlib,random,time,tempfile,threading,concurrent.futures as cf
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from live_compare import nodes
from research_metrics import ROOT,folder,read
from ws_user import user

def samples():
    cfg=next(x for x in read(folder(52)) if x['kind']=='cohort')
    images={}
    for d in [folder(52)]+[ROOT/'runs'/p for p in cfg['files']]:
        for x in read(d):
            if x['kind']=='user' and x.get('ok') and x.get('logo_bytes',0)>1048576:
                images.setdefault(x['image'],x)
    jobs=list(images.values())
    assert len(jobs)==19 and all(x.get('meta') and x.get('logo_sha') for x in jobs)
    random.Random(65).shuffle(jobs)
    return jobs

def run(jobs,wide):
    d=Path(tempfile.mkdtemp(prefix='window65-',dir=ROOT/'runs'));print(d,flush=True)
    with contextlib.ExitStack() as stack,(d/'events.jsonl').open('x') as f:
        lock=threading.Lock()
        def log(**kw):
            with lock:print(json.dumps(dict(at=time.time(),**kw)),file=f,flush=True)
        arms=nodes(stack,d,log,['base','merged'],trace51=True,wide65=wide)
        log(kind='config',wide=wide)
        with cf.ThreadPoolExecutor(2) as pool:
            for r in jobs:
                ev=dict(token=r['token'],meta=r['meta'],t0=time.time())
                log(kind='pair',**ev,expected=r['image'],sha=r['logo_sha'],size=r['logo_bytes'])
                tasks=[pool.submit(user,'eight' if k==wide else 'four',arms[k][0].ipfs_gateway,ev,log,True) for k in arms]
                for task in tasks:task.result()
        time.sleep(6)
        log(kind='end')
if __name__=='__main__':
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    jobs=samples()
    run(jobs,'merged')
    run(jobs[::-1],'base')
