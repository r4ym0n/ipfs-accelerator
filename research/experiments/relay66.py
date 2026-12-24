"""Live paired R63 readers. Only one receives R64 image hints; identical frozen mapping."""
import asyncio,concurrent.futures as cf,contextlib,json,os,tempfile,time,threading,hashlib
from pathlib import Path
from live_compare import ROOT,nodes
from logo_sources import feed
from image_race import ImageRace,gateway_reader,root
from index61 import frozen
import pump_chain

def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    d=Path(tempfile.mkdtemp(prefix='relay66-',dir=ROOT/'runs'));print(d,flush=True)
    prior=frozen()
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**v):
            with lock:print(json.dumps(dict(at=time.time(),**v)),file=f,flush=True)
        discovery=d/'discovery';discovery.mkdir()
        src=nodes(stack,discovery,log,['demand'])['demand'][0]
        arms=nodes(stack,d,log,['base','merged'])
        def reader(cfg):
            r=ImageRace(gateway_reader(cfg.ipfs_gateway),':memory:')
            stack.callback(r.close)
            with r.db:r.db.executemany('INSERT INTO verified_images VALUES (?,?,?)',[(m,*v) for m,v in prior.items()])
            return r
        source=reader(src)
        clients=[reader(arms[k][0]) for k in ('base','merged')]
        users=stack.enter_context(cf.ThreadPoolExecutor(24))
        signals=stack.enter_context(cf.ThreadPoolExecutor(4))
        seen=set();sent=set()
        def pick(m):return hashlib.sha256(('66'+m).encode()).digest()[0]%2
        def send(x):
            m=x['meta']
            try:
                if m in prior:c,mode=prior[m][0],'cached'
                else:c,mode=source._get('meta',m,time.monotonic()+6)
                ready=time.time()
                status=clients[pick(m)].offer(c)
                log(kind='hint',token=x['token'],source=x['source'],meta=m,image=c,mode=mode,ready=ready,status=status)
            except Exception as exc:log(kind='error_hint',error=type(exc).__name__)
        def signal(**x):
            if x['kind']!='ws':log(**x);return
            k=x['token'],x['meta']
            if k in sent or not root(k[1]):return
            sent.add(k)
            signals.submit(send,x)
        def get(x,i):
            m=x['meta']; t=x['t0']
            row=dict(kind='user',token=x['token'],meta=m,t0=t,arm='hint' if i==pick(m) else 'control',node=i,ok=False)
            try:
                c,body,path,flight=clients[i].resolve(m,10-(time.time()-t))
                ms=(time.time()-t)*1000
                row.update(image=c,logo_sha=hashlib.sha256(body).hexdigest(),logo_end=ms,path=path,flight=flight,ok=ms<=10000)
            except Exception as e:row['error']=type(e).__name__
            log(**row)
        def emit(**x):
            if 'token' not in x:log(kind='subscription',**x);return
            if x['token'] in seen:return
            seen.add(x['token']);log(kind='chain',**x)
            if x['meta']:
                for i in range(2):users.submit(get,x,i)
        async def run():
            pump_chain.emit=emit
            tasks=[asyncio.create_task(feed(n,u,signal)) for n,u in [('PumpDev','wss://pumpdev.io/ws'),('PumpPortal','wss://pumpportal.fun/api/data')]]
            try:
                await asyncio.sleep(2)
                await pump_chain.run(145,'api.mainnet.solana.com')
            except Exception as e:log(kind='gap',error=type(e).__name__)
            finally:
                for t in tasks:t.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
        asyncio.run(run())
        signals.shutdown();users.shutdown()
        log(kind='end')
if __name__=='__main__':main()
