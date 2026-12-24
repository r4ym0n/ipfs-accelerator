"""Start from a platform event and join independently captured processed logs later."""
import asyncio,contextlib,concurrent.futures,json,os,tempfile,time,threading
from pathlib import Path
from live_compare import ROOT,nodes
from ws_user import user
from logo_sources import feed
async def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1')
    d=Path(tempfile.mkdtemp(prefix='before56-',dir=ROOT/'runs'))
    print(d,flush=True)
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**x):
            with lock:print(json.dumps(dict(at=time.time(),**x)),file=f,flush=True)
        a=nodes(stack,d,log,['demand'],trace51=True)['demand'][0]
        seen=set()
        with concurrent.futures.ThreadPoolExecutor(4) as workers:
            def emit(**x):
                log(**x)
                if x['kind']=='ws' and x['meta'] and x['token'] not in seen:
                    seen.add(x['token'])
                    workers.submit(user,'pumpdev',a.ipfs_gateway,x,log,True)
            try:await asyncio.wait_for(feed('PumpDev','wss://pumpdev.io/ws',emit),150)
            except asyncio.TimeoutError:pass
            log(kind='stopped')
        log(kind='end')
if __name__=='__main__':asyncio.run(main())
