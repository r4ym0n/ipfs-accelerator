"""Two-hour isolated BSC logo pilot. Run from the repository root."""
import asyncio, collections, io, json, re, sys, time, os, math, concurrent.futures
import websockets
from PIL import Image
import watch
from live import FILE, FLAP, PORTAL, TOPIC, cid, blocked
from reader import fetch
from pooled import acquire, release

clock=time.monotonic
def ms(t):return round((clock()-t)*1000,2)
def emit(kind,**data):
    print(json.dumps(dict(kind=kind,ts=time.time(),**data),separators=(',',':')),flush=True)

class Cache:
    def __init__(self,limit=512):
        self.limit=limit
        self.items=collections.OrderedDict()
        self.busy={}
    async def get(self,key,fn):
        if key in self.items:
            expires,data=self.items[key]
            if expires>clock():
                self.items.move_to_end(key)
                return data,'hit'
            del self.items[key]
        if key in self.busy:
            return await asyncio.shield(self.busy[key]),'join'
        job=self.busy[key]=asyncio.create_task(fn())
        try:
            result=await job
            if result.get('body') and result.get('trusted'):
                self.items[key]=(clock()+300,result)
                while len(self.items)>self.limit:self.items.popitem(last=False)
            return result,'cold'
        finally:self.busy.pop(key,None)

def decode(ev):
    if not ev.get('topics'):return
    addr=ev['address'].lower()
    sig=ev['topics'][0]
    b=bytes.fromhex(ev['data'][2:])
    if addr==watch.FOUR and sig==watch.FT and len(b)>=256:
        return 'four','0x'+b[44:64].hex(),int.from_bytes(b[64:96],'big')
    if addr==PORTAL.lower() and sig==TOPIC and len(b)>=224:
        p=int.from_bytes(b[192:224],'big')
        n=int.from_bytes(b[p:p+32],'big')
        uri=b[p+32:p+32+n].decode(errors='replace').strip() if 0<n<1024 else ''
        return 'flap','0x'+b[108:128].hex(),cid(uri)

def evidence(row,path,rid,mode):
    if row.get('address_present') and not row.get('bound'):return 'conflict'
    if mode=='id' and row.get('digest') and not row.get('id_match'):return 'conflict'
    if not path:return 'missing'
    if row.get('bound'):return 'confirmed'
    return 'candidate' if mode=='id' and rid and row.get('id_match') else 'missing'

def webp(px):
    out=io.BytesIO()
    px.save(out,'WEBP',quality=75,method=2)
    data=out.getvalue()
    with Image.open(io.BytesIO(data)) as im:im.load()
    return data

class Pilot:
    def __init__(self):
        self.cache=Cache()
        self.bound=collections.OrderedDict()
        self.active={}
        self.jobs=set()
        self.sem=asyncio.Semaphore(6)
        self.count=collections.Counter()
    async def call(self,fn,*args):
        async with self.sem:
            return await asyncio.to_thread(fn,*args)
    async def image(self,t,site,ref):
        async def produce():
            hosts=['static.four.meme'] if site=='four' else [FILE,FLAP]
            path=ref if site=='four' else '/ipfs/'+ref
            replies=[asyncio.create_task(self.call(fetch,t,h,path,'full',ref,acquire,release)) for h in hosts]
            errors=[]
            for future in asyncio.as_completed(replies):
                row,px,_=await future
                if px is None:
                    errors.append(row.get('status') or row.get('error'))
                    continue
                trusted=site=='four' or row.get('verified') is True
                data=await self.call(webp,px)
                for other in replies:
                    if not other.done():other.add_done_callback(lambda f:None if f.cancelled() else f.exception())
                return dict(body=data,trusted=trusted,n=row['n'],sha=row['sha'],host=row['host'],
                            decoded=row['done'],verified=row.get('verified'),fmt=row['fmt'])
            return dict(errors=errors)
        data,state=await self.cache.get((site,ref),produce)
        info={k:v for k,v in data.items() if k not in ('body','decoded')}
        info.update(state=state,ready=ms(t))
        if data.get('body'):
            info.update(thumb=len(data['body']),decoded=data['decoded'] if state=='cold' else info['ready'])
        return info,data.get('body')
    async def flap(self,t,root,out):
        if not root:
            out['reason']='unsupported'
            return None
        replies=[asyncio.create_task(self.call(fetch,t,h,'/ipfs/'+root,'meta',root,acquire,release)) for h in (FILE,FLAP)]
        first=None
        out['metadata_sources']=[]
        for future in asyncio.as_completed(replies):
            r,c,_=await future
            out['metadata_sources'].append({k:r[k] for k in ('host','status','error','done','verified') if k in r})
            if c and not first:
                first=(r,c)
                out.update(path_ms=ms(t),ref=watch.digest(c),metadata_verified=r.get('verified'))
                job=asyncio.create_task(self.image(t,'flap',c))
            elif c and c!=first[1]:out['conflict']=True
        if not first:
            out['reason']='sources_stopped' if all(x.get('error')=='blocked' for x in out['metadata_sources']) else 'no_metadata'
            return None
        out['image'],body=await job
        if not first[0].get('verified') or not out['image'].get('trusted'):
            out['reason']='unverified_or_missing'
            return None
        return body
    async def four(self,t,token,rid,out):
        if watch.BLOCK.is_set():
            out['reason']='host_blocked'
            return None
        row,path=await self.call(watch.lookup,t,token,rid,'id')
        out['id']=row
        status=evidence(row,path,rid,'id')
        if status=='conflict':
            out['conflict']=True
            return None
        body=None
        if path:
            out.update(path_ms=ms(t),ref=row['digest'])
            out['image'],body=await self.image(t,'four',path)
            emit('candidate',token=token,path_ms=out['path_ms'],image=out['image'])
            if status=='confirmed' and body:return body
        for delay in (6,25,70):
            if watch.BLOCK.is_set():break
            await asyncio.sleep(max(0,t+delay-clock()))
            check,latest=await self.call(watch.lookup,t,token,rid,'addr')
            out.setdefault('checks',[]).append([delay,check.get('status'),check.get('bound')])
            if evidence(check,latest,rid,'addr')=='conflict':
                out['conflict']=True
                return None
            if not latest or not check.get('bound'):continue
            if path and path!=latest:
                out['conflict']=True
                return None
            out['confirm_ms']=ms(t)
            if not body:
                out.setdefault('path_ms',ms(t))
                out.update(fallback=True,ref=check['digest'])
                out['image'],body=await self.image(t,'four',latest)
            return body
        out['reason']='host_blocked' if watch.BLOCK.is_set() else 'pending'
    async def process(self,t,token,site,ref,key):
        out=dict(token=token,site=site,key=key)
        try:
            body=await (self.four(t,token,ref,out) if site=='four' else self.flap(t,ref,out))
            if body and not out.get('conflict') and self.active.get(token)==key:
                self.bound[token]=body
                if len(self.bound)>1024:self.bound.popitem(last=False)
                out['available']=ms(t)
        except Exception as exc:out['error']=type(exc).__name__
        finally:
            self.count['confirmed' if 'available' in out else 'missing']+=1
            emit('result',**out)
    def on_log(self,ev,t):
        obj=decode(ev)
        if not obj:return
        site,token,ref=obj
        key=ev['blockHash']+':'+ev['logIndex']
        if ev.get('removed'):
            if self.active.get(token)==key:
                del self.active[token]
                self.bound.pop(token,None)
                emit('removed',key=key)
            return
        if token in self.active:return
        self.active[token]=key
        self.count[site]+=1
        emit('event',key=key,site=site,token=token,block=int(ev['blockNumber'],16))
        if len(self.jobs)>=96:
            emit('result',key=key,site=site,token=token,reason='overload')
            return
        job=asyncio.create_task(self.process(t,token,site,ref,key))
        self.jobs.add(job)
        job.add_done_callback(self.jobs.discard)

async def monitor(start,seconds):
    watch.PREFETCH=watch.REUSE=True
    pilot=Pilot()
    await asyncio.sleep(max(0,start-time.time()))
    end=clock()+seconds-(time.time()-start)
    emit('start',duration=seconds,scheduled=start)
    async def beat():
        while True:
            emit('beat',counts=dict(pilot.count),pending=len(pilot.jobs),blocked=sorted(blocked),four_block=watch.BLOCK.is_set())
            await asyncio.sleep(60)
    pulse=asyncio.create_task(beat())
    attempt=0
    while clock()<end:
        try:
            async with websockets.connect('wss://bsc-rpc.publicnode.com',open_timeout=8,close_timeout=2,ping_interval=18,ping_timeout=12,max_size=2<<20) as ws:
                async def rpc(i,m,p):
                    await ws.send(json.dumps(dict(jsonrpc='2.0',id=i,method=m,params=p)))
                    return json.loads(await asyncio.wait_for(ws.recv(),8))['result']
                if int(await rpc(1,'eth_chainId',[]),16)!=56:raise ValueError('chain')
                sub=await rpc(2,'eth_subscribe',['logs',dict(address=[watch.FOUR,PORTAL],topics=[[watch.FT,TOPIC]])])
                emit('connected')
                while clock()<end:
                    try:raw=await asyncio.wait_for(ws.recv(),end-clock())
                    except asyncio.TimeoutError:break
                    t=clock()
                    p=json.loads(raw).get('params',{})
                    if t<end and p.get('subscription')==sub:
                        attempt=0
                        pilot.on_log(p['result'],t)
        except Exception as exc:
            emit('disconnect',error=type(exc).__name__)
            await asyncio.sleep(max(0,min(end-clock(),2**min(attempt,5))))
            attempt+=1
    emit('window_closed',pending=len(pilot.jobs))
    if pilot.jobs:await asyncio.wait(list(pilot.jobs),timeout=95)
    pulse.cancel()
    emit('done',counts=dict(pilot.count),pending=len(pilot.jobs))

if __name__=='__main__':
    asyncio.run(monitor(int(sys.argv[1]),int(sys.argv[2])))
