"""Use two optional warm slots in the lab, with direct requests always able to join."""
import os,contextlib,concurrent.futures as cf,random,json,time,threading,tempfile,sys
from pathlib import Path
from live_compare import ROOT,nodes,fetchd
from ws_user import user
from research_metrics import folder,read
def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    d=Path(tempfile.mkdtemp(prefix='reserve58-',dir=ROOT/'runs'));print(d,flush=True)
    reverse='--reverse' in sys.argv
    order=['base','merged']
    if reverse:order.reverse()
    foreground=[r for r in read(folder(51)) if r.get('ok')][:60]
    excluded={r['image'] for r in foreground}
    bg=[]
    for row in read(folder(52)):
        if row.get('ok') and row['image'] not in excluded:
            bg.append(row['image']);excluded.add(row['image'])
    for row in map(json.loads,(ROOT/'runs/projected-r44/public.jsonl').open()):
        if row['kind']=='raydium.io' and row['c'] not in excluded:
            bg.append(row['c']);excluded.add(row['c'])
    assert len(bg)>=80 and len(foreground)==60
    random.Random(58).shuffle(foreground)
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**x):
            with lock:print(json.dumps(dict(at=time.time(),**x)),file=f,flush=True)
        arms=nodes(stack,d,log,order)
        def warm(a,c,idx,mode):
            t=time.time()
            try:
                fetchd.direct_warm(a.accelerator_socket,a.ipfs_api,c,fetchd.MAX_IMAGE_BYTES,6.5);err=''
            except Exception as e:err=str(e) if str(e)=='local RPC 503' else type(e).__name__
            log(kind='hint',wave=idx,mode=mode,elapsed=(time.time()-t)*1000,err=err)
        with cf.ThreadPoolExecutor(18) as pool:
            for w in range(20):
                jobs=[]
                for k in order:
                    mode='reserve' if k==order[w%2] else 'normal'
                    lim=2 if mode=='reserve' else 4
                    for c in bg[4*w:4*w+lim]:jobs.append(pool.submit(warm,arms[k][0],c,w,mode))
                log(kind='wave',wave=w,reserve=order[w%2])
                for r in foreground[3*w:3*w+3]:
                    ev=dict(t0=time.time(),token=r['token'],meta=r['meta'])
                    for k in order:
                        mode='reserve' if k==order[w%2] else 'normal'
                        jobs.append(pool.submit(user,mode,arms[k][0].ipfs_gateway,ev,log))
                for j in jobs:j.result()
        log(kind='end')
if __name__=='__main__':main()
