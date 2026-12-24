"""Live Raydium list hints, activated only when browser requests corresponding image."""
import sys,subprocess,os,threading,json,time,tempfile,contextlib,concurrent.futures as cf
from live_compare import ROOT,nodes,fetchd
from ws_user import root,user
from pathlib import Path
def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    d=Path(tempfile.mkdtemp(prefix='ray-demand-',dir=ROOT/'runs'))
    print(d,flush=True)
    with (d/'events.jsonl').open('x') as f, contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**v):
            with lock:print(json.dumps(dict(at=time.time(),**v)),file=f,flush=True)
        order=['base','merged']
        reverse='--reverse' in sys.argv
        if reverse:order.reverse()
        arms=nodes(stack,d,log,order)
        time.sleep(4)
        cap=threading.BoundedSemaphore(2)
        def warm(k,c,t):
            if not cap.acquire(False):
                log(kind='hint',token=c,err='budget',delay=(time.time()-t)*1000)
                return
            try:
                a=arms[k][0]
                t1=time.time()
                try:
                    fetchd.direct_warm(a.accelerator_socket,a.ipfs_api,c,fetchd.MAX_IMAGE_BYTES,6.5)
                    err=''
                except Exception as exc:err=str(exc) if str(exc)=='local RPC 503' else type(exc).__name__
                log(kind='hint',token=c,err=err,delay=(t1-t)*1000)
            finally:cap.release()
        def admitted(k,c,t,v):
            if time.time()-t<9.5 and '--serial' not in sys.argv:
                hints.submit(warm,k,c,t)
            else:log(kind='hint',token=c,err='late',delay=(time.time()-t)*1000)
            with cf.ThreadPoolExecutor(2) as readers:
                pending=[readers.submit(user,name,arms[name][0].ipfs_gateway,v,log) for name in order]
                for task in pending:task.result()
        known={}; seen=set();n=0
        cmd=[ROOT/'.browser-env/bin/python',ROOT/'research/experiments/public_pages.py',d,'firefox','27','ray']
        with cf.ThreadPoolExecutor(3) as hints,cf.ThreadPoolExecutor(3 if "--queue" in sys.argv else 96) as pool,subprocess.Popen(cmd,cwd=ROOT) as browser:
            src=d/'ray.jsonl'
            while not src.exists() and browser.poll() is None:time.sleep(.01)
            with src.open() as stream:
                while True:
                    pos=stream.tell()
                    line=stream.readline()
                    if line and not line.endswith('\n'):
                        if browser.poll() is not None:raise ValueError('partial row after exit')
                        stream.seek(pos)
                        time.sleep(.003)
                        continue
                    if not line:
                        if browser.poll() is not None:break
                        time.sleep(.003);continue
                    row=json.loads(line)
                    if row['kind']=='list':
                        c=root(row['image']);meta=root(row['meta'])
                        if c and meta:known.setdefault(c,set()).add(meta)
                    if row['kind']!='image_request':continue
                    for c in row['roots']:
                        if c in seen:continue
                        seen.add(c)
                        if len(known.get(c,()))!=1:continue
                        t=row['at'];v=dict(token=c,meta=next(iter(known[c])),t0=t)
                        k=order[n%2];n+=1
                        log(kind='pair',group='live',warm=k,expected=c,**v)
                        if '--queue' in sys.argv:
                            pool.submit(admitted,k,c,t,v)
                            continue
                        pool.submit(warm,k,c,t)
                        for name in order:pool.submit(user,name,arms[name][0].ipfs_gateway,v,log)
        log(kind='end',n=n,known=len(known),images=len(seen))
if __name__=='__main__':main()
