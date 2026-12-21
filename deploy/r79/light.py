"""PumpDev -> bounded direct Bitswap only, vs demand. No second PumpDev connection."""
import asyncio,concurrent.futures as cf,json,os,re,sys,tempfile,threading,time
from pathlib import Path
import chain,reader,service,websockets
class Route:
    def __init__(self):
        self.roots={}
        self.tokens=set()
        self.started=set()
    def side(self,c):
        return self.roots.setdefault(c,len(self.roots)%2)
    def hint(self,k,c):
        i=self.side(c)
        if c in self.started:return i,'duplicate'
        if k in self.tokens:return i,'late'
        self.started.add(c)
        return i,'offer'

async def collect(seconds,nodes,log,pool):
    route=Route()
    def sender(path,api,c,limit,timeout):
        t=time.time()
        try:
            service.f.direct_warm(path,api,c,limit,timeout)
            log(kind='ack',meta=c,start=t,ok=True)
        except Exception as e:log(kind='ack',meta=c,start=t,ok=False,error=type(e).__name__)
    warm=[service.f.EarlyRoots(n[2],n[1],sender) for n in nodes]
    async def feed():
        try:
            async with websockets.connect('wss://pumpdev.io/ws',open_timeout=8,close_timeout=2,max_size=2<<20) as ws:
                await ws.send(json.dumps({'method':'subscribeNewToken'}))
                log(kind='connected')
                async for raw in ws:
                    t=time.time()
                    try:r=json.loads(raw)
                    except ValueError:continue
                    if not isinstance(r,dict):continue
                    e=r['data'] if isinstance(r.get('data'),dict) else r
                    k=e.get('mint') or e.get('token')
                    if not isinstance(k,str) or not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',k) or e.get('txType') not in (None,'create'):continue
                    c=service.root(e.get('uri') or e.get('metadataUri') or e.get('metadata_uri'))
                    if not c:continue
                    i,state=route.hint(k,c)
                    if state=='offer' and not warm[i].offer(c):state='skip'
                    log(kind='hint',token=k,meta=c,side=i,t0=t,state=state)
            log(kind='closed')
        except Exception as e:
            log(kind='error',error=type(e).__name__,code=getattr(getattr(e,'rcvd',None),'code',None))
    def emit(**r):
        if 'token' not in r:log(kind='subscription',**r);return
        if r['token'] in route.tokens:return
        route.tokens.add(r['token'])
        j=route.side(r['meta']) if r['meta'] else None
        log(kind='chain',side=j,**r)
        if j is not None:
            for i in [0,1]:
                pool.submit(reader.user,'light' if i==j else 'control','http://'+nodes[i][0]['gateway'],r,log,True)
    chain.emit=emit
    task=asyncio.create_task(feed())
    try:
        await asyncio.sleep(3)
        if task.done():raise RuntimeError('feed ended')
        await chain.run(seconds,'api.mainnet.solana.com')
        await asyncio.sleep(3)
    finally:
        task.cancel()
        await asyncio.gather(task,return_exceptions=True)
        for _ in range(75):
            if all(not w.active for w in warm):break
            await asyncio.sleep(.1)
def main(sec):
    os.umask(0o077)
    d=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix='trial-'))
    print(d,flush=True)
    lock=threading.Lock()
    with (d/'events.jsonl').open('x') as out,service.node(d/'a') as a,service.node(d/'b') as b:
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        log(kind='start',peers=[a[0]['peers'],b[0]['peers']])
        with cf.ThreadPoolExecutor(36) as pool:asyncio.run(collect(sec,[a,b],log,pool))
        log(kind='end')
if __name__=='__main__':main(int(sys.argv[1]))
