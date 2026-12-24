"""Shared fixed and adaptive window experiment. Identical demand, three isolated stores."""
from pathlib import Path
import sys,random,time,contextlib,os,threading,tempfile,json,concurrent.futures as cf
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from window65.run import samples
from live_compare import ROOT,nodes
from research_metrics import folder,read
from ws_user import user

def schedule():
    big=samples()
    seen={x['image'] for x in big}
    small=[]
    for x in read(folder(52)):
        if x.get('ok') and x['logo_bytes']<=262144 and x['image'] not in seen:
            seen.add(x['image']);small.append(x)
    rng=random.Random(67)
    rng.shuffle(small)
    waves=[]
    for i in range(9):
        n=3 if i%2==0 else 1
        wave=[big.pop() for j in range(n)]+[small.pop() for j in range(6-n)]
        rng.shuffle(wave)
        waves.append(wave)
    assert len({r['meta'] for w in waves for r in w})==54
    return waves

def run(waves,order):
    d=Path(tempfile.mkdtemp(prefix='mixed68-',dir=ROOT/'runs'));print(d,flush=True)
    with contextlib.ExitStack() as stack,(d/'events.jsonl').open('x') as f:
        lock=threading.Lock()
        def log(**kw):
            with lock:print(json.dumps(dict(at=time.time(),**kw)),file=f,flush=True)
        gateways={}
        for name in order:
            parent=d/name;parent.mkdir()
            a=nodes(stack,parent,log,['demand'],trace51=True,wide65='demand' if name=='eight' else None,adaptive68=name=='auto')
            gateways[name]=a['demand'][0].ipfs_gateway
        log(kind='config',order=order)
        time.sleep(4)
        with cf.ThreadPoolExecutor(18) as pool:
            for i,w in enumerate(waves):
                futures=[]
                start=time.time()
                for j,x in enumerate(w):
                    ev=dict(token=x['token'],meta=x['meta'],t0=start)
                    log(kind='pair',wave=i,**ev,expected=x['image'],sha=x['logo_sha'],size=x['logo_bytes'])
                    k=(i+j)%3
                    for name in order[k:]+order[:k]:futures.append(pool.submit(user,name,gateways[name],ev,log,True))
                for task in futures:task.result()
        time.sleep(6)
        log(kind='end')
if __name__=='__main__':
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    jobs=schedule()
    run(jobs,['four','auto','eight'])
    run(jobs[::-1],['eight','auto','four'])
