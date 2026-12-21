"""Same-mint trial. Rotate physical roles by first observed metadata root."""
import asyncio,concurrent.futures as cf,contextlib,json,os,re,sys,tempfile,threading,time
from pathlib import Path
import chain,reader78,service,live81,websockets
class Trial:
    def __init__(self,nodes,log,pool):
        self.nodes,self.log,self.pool=nodes,log,pool
        self.arms=['demand','light','assist'] if len(nodes)==3 else ['demand','assist']
        self.positions={};self.chain={};self.feed={};self.images={};self.used=set();self.started=set()
        self.warm=[service.f.EarlyRoots(n[2],n[1],self.send) for n in nodes]
    def roles(self,c):
        i=self.positions.setdefault(c,len(self.positions)%len(self.nodes))
        return {name:(i+j)%len(self.nodes) for j,name in enumerate(self.arms)}
    def send(self,path,api,c,limit,timeout):
        start=time.time()
        try:
            service.f.direct_warm(path,api,c,limit,timeout)
            ok=True
        except Exception:ok=False
        self.log(kind='ack',role='meta' if limit==service.f.MAX_META_BYTES else 'image',cid=c,start=start,ok=ok)
    def pump(self,k,c,t):
        if k in self.feed:return
        self.feed[k]=(c,t)
        roles=self.roles(c)
        result={}
        if k not in self.chain and c not in self.started:
            self.started.add(c)
            for name in ['light','assist']:
                result[name]=self.warm[roles[name]].offer(c)
        self.log(kind='pump',token=k,meta=c,t0=t,result=result)
        self.maybe(k)
    def maybe(self,k):
        if k in self.used or k not in self.images:return
        event=self.chain.get(k)
        if event is None and k not in self.feed:return
        c,t=(event['meta'],event['t0']) if event else self.feed[k]
        image,stamp=self.images[k]
        self.used.add(k)
        if not c:status='unsupported'
        elif abs(stamp-t)>3:status='expired'
        elif k in reader78.flags:status='late'
        else:
            w=self.warm[self.roles(c)['assist']]
            status='launch' if w.offer(image,meta=False) else 'busy'
        self.log(kind='decision',token=k,meta=c,image=image,status=status,before_chain=event is None)
    def board(self,**r):
        if r['kind']=='new':
            k=r['token']
            if k not in self.images:
                self.images[k]=(r['image'],r['t0'])
                self.log(**r)
                self.maybe(k)
        elif r['kind']!='old':self.log(**r)
    def emit(self,**r):
        if 'token' not in r:self.log(kind='subscription',**r);return
        k=r['token']
        if k in self.chain:return
        self.chain[k]=r
        roles=self.roles(r['meta']) if r['meta'] else {}
        self.log(kind='chain',roles=roles,**r)
        self.maybe(k)
        for name,i in sorted(roles.items(),key=lambda item:item[1]):
            self.pool.submit(reader78.user,name,'http://'+self.nodes[i][0]['gateway'],r,self.log,True)
    async def subscribe(self):
        try:
            async with websockets.connect('wss://pumpdev.io/ws',open_timeout=8,close_timeout=1,max_size=2<<20) as ws:
                await ws.send(json.dumps(dict(method='subscribeNewToken')))
                self.log(kind='connected')
                async for raw in ws:
                    t=time.time()
                    try:r=json.loads(raw)
                    except ValueError:continue
                    if not isinstance(r,dict):continue
                    e=r['data'] if isinstance(r.get('data'),dict) else r
                    k=e.get('mint') or e.get('token')
                    if not isinstance(k,str) or not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',k) or e.get('txType') not in (None,'create'):continue
                    c=service.root(e.get('uri') or e.get('metadataUri') or e.get('metadata_uri'))
                    if c:self.pump(k,c,t)
                self.log(kind='closed')
        except Exception as e:self.log(kind='pump_error',error=type(e).__name__,code=getattr(getattr(e,'rcvd',None),'code',None))
    async def run(self,sec):
        chain.emit=self.emit
        tasks=[asyncio.create_task(live81.feed(self.board))]
        if 'light' in self.arms:tasks.append(asyncio.create_task(self.subscribe()))
        try:
            await asyncio.sleep(4)
            if any(t.done() for t in tasks):raise RuntimeError('early disconnect')
            await chain.run(sec,'api.mainnet.solana.com')
            await asyncio.sleep(4)
        finally:
            for t in tasks:t.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            for _ in range(72):
                if all(not w.active for w in self.warm):break
                await asyncio.sleep(.1)
def main(sec,count):
    assert count in (2,3)
    os.umask(0o077)
    d=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix='ab-'))
    print(d,flush=True)
    lock=threading.Lock()
    with contextlib.ExitStack() as s:
        out=s.enter_context((d/'events.jsonl').open('x'))
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        nodes=[s.enter_context(service.node(d/str(i))) for i in range(count)]
        log(kind='start',peers=[n[0]['peers'] for n in nodes])
        with cf.ThreadPoolExecutor(48) as pool:asyncio.run(Trial(nodes,log,pool).run(sec))
        log(kind='end')
if __name__=='__main__':main(*map(int,sys.argv[1:]))

