"""Use the public list only while a known chain request is waiting for metadata."""
import asyncio,concurrent.futures as cf,json,os,tempfile,threading,time
from pathlib import Path
import board77,service,chain,reader78 as reader
def main():
    os.umask(0o077)
    d=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix='ab-'))
    print(d,flush=True)
    lock=threading.Lock()
    with (d/'events.jsonl').open('x') as out,service.node(d/'a') as a,service.node(d/'b') as b:
        nodes=[a,b]
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        log(kind='start',peers=[n[0]['peers'] for n in nodes])
        events={};chosen=set();busy=threading.BoundedSemaphore(2)
        with cf.ThreadPoolExecutor(36) as pool:
            def emit(**r):
                if 'token' not in r:log(kind='subscription',**r);return
                k=r['token']
                if k in events:return
                r['side']=len(events)%2
                events[k]=r
                log(kind='chain',**r)
                if r['meta']:
                    for i in [0,1]:
                        name='assist' if i==r['side'] else 'control'
                        pool.submit(reader.user,name,'http://'+nodes[i][0]['gateway'],r,log,True)
            chain.emit=emit
            def preload(k,c):
                _,api,sock,*_=nodes[events[k]['side']]
                try:
                    service.f.direct_warm(sock,api,c,4<<20,6.5)
                    log(kind='ack',token=k,ok=True)
                except Exception as e:log(kind='ack',token=k,ok=False,error=type(e).__name__)
                finally:busy.release()
            def board(**r):
                if r['kind']=='hint':return
                if r['kind']!='fields':log(**r);return
                if len(r['c'])!=1:return
                active=[m for m in r['m'] if m in events and 0<=r['t0']-events[m]['t0']<=3]
                if len(active)!=1:return
                k=active[0]
                if k in chosen or not events[k]['meta']:return
                chosen.add(k)
                c=r['c'][0]
                if service.root(c)!=c:return
                if flags.get(k) is not None:why='late'
                elif not busy.acquire(False):why='budget'
                else:
                    why='launch'
                    pool.submit(preload,k,c)
                log(kind='candidate',token=k,image=c,t0=r['t0'],why=why)
            flags=reader.flags
            async def run():
                task=asyncio.create_task(board77.observe(145,board))
                try:
                    await asyncio.sleep(4)
                    await chain.run(130,'api.mainnet.solana.com')
                    await task
                finally:
                    if not task.done():task.cancel()
                    await asyncio.gather(task,return_exceptions=True)
            asyncio.run(run())
        log(kind='end')
if __name__=='__main__':main()
