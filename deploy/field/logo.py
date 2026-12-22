"""Loopback-only logo sidecar for the R196 lab."""
import asyncio, io, json, os, re, time
from collections import OrderedDict, deque
import aiohttp
from aiohttp import web
from PIL import Image, ImageOps
from settings import endpoint
from fetchd import decode_cid, verify_block, split_ipfs_ref

Image.MAX_IMAGE_PIXELS = 16000000
PARAMS = '?img-width=240&img-height=240&img-fit=scale-down&img-format=webp&img-quality=80'

def logo(data, remote, size=240, quality=80):
    with Image.open(io.BytesIO(data), formats=['PNG','JPEG','WEBP','GIF']) as im:
        if im.width*im.height > Image.MAX_IMAGE_PIXELS:
            raise ValueError('pixels')
        if remote and (im.format != 'WEBP' or max(im.size)>size):
            raise ValueError('format')
        im.load()
        if remote and not getattr(im,'is_animated',False):
            return bytes(data)
        im.thumbnail((size,size), Image.Resampling.LANCZOS)
        out = io.BytesIO()
        ImageOps.exif_transpose(im).convert('RGBA').save(out,'WEBP',quality=quality)
        return out.getvalue()

def valid(cid):
    if not re.fullmatch(r'Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{58}',cid):
        return False
    try:
        parsed = decode_cid(cid)
    except (IndexError, OverflowError, ValueError):
        return False
    return bool(parsed and parsed[0] in (85,112) and parsed[1]==18 and len(parsed[2])==32 and any(parsed[2]))

class PinBudget:
    """Shared by both paths, called only on the aiohttp event loop."""
    def __init__(self,limit):
        if not 0<=limit<=10000:
            raise ValueError('PINATA_RPM')
        self.limit=limit
        self.times=deque()

    def take(self):
        t=time.monotonic()
        while self.times and self.times[0]<=t-60:
            self.times.popleft()
        if len(self.times)>=self.limit:
            return False
        self.times.append(t)
        return True

async def reused(session,ctx,params):
    ctx.trace_request_ctx['reused']=True

async def connected(session,ctx,params):
    row=ctx.trace_request_ctx
    row['reused']=False
    row['connect_ms']=round((time.monotonic()-row['t'])*1000,2)

class Gateway:
    event='logo'

    def accept(self,result):
        return result

    def start_job(self,cid):
        if cid not in self.jobs:
            self.jobs[cid]=asyncio.create_task(self.race(cid))
        return self.jobs[cid]

    def __init__(self,kubo,pin,delay=.05,capacity=1024,rpm=60):
        self.size=int(os.getenv('LOGO_SIZE','240'))
        self.quality=int(os.getenv('LOGO_QUALITY','80'))
        self.params=PARAMS.replace('240',str(self.size)).replace('quality=80','quality='+str(self.quality))
        self.budget=PinBudget(rpm)
        if not 0 <= delay <= 0.3: raise ValueError('LOGO_DELAY_MS must be 0..300')
        self.urls={'kubo':kubo,'pinata':pin}
        self.cache=OrderedDict()
        self.used=0
        self.jobs={}
        self.delay=delay
        self.capacity=capacity
        self.decode=asyncio.Semaphore(2)

    async def lifecycle(self,app):
        trace=aiohttp.TraceConfig()
        trace.on_connection_reuseconn.append(reused)
        trace.on_connection_create_end.append(connected)
        pool=aiohttp.TCPConnector(keepalive_timeout=60,limit=32,limit_per_host=16)
        async with aiohttp.ClientSession(connector=pool,trace_configs=[trace],auto_decompress=False,
                                         timeout=aiohttp.ClientTimeout(total=4.6)) as self.http:
            yield
            await self.stop_jobs()

    async def stop_jobs(self):
        jobs=list(self.jobs.values())
        for j in jobs: j.cancel()
        await asyncio.gather(*jobs,return_exceptions=True)

    async def fetch(self,cid,src):
        remote=src=='pinata'
        limit=512*1024 if remote else 16*1024*1024
        url=self.urls[src]+'/ipfs/'+cid+(self.params if remote else '')
        buf=await self.download(url,limit)
        # Some small images are returned unchanged despite the WebP parameters.
        # Only treat a remote response as an original after raw CID verification.
        if remote:
            parsed=decode_cid(cid)
            if parsed[0]==85 and verify_block(parsed,buf):
                remote=False
        return await self.convert(buf,remote)

    def inspect_prefix(self,url,response,buf):
        pass

    async def download(self,url,limit):
        row={'t':time.monotonic()}
        client=self.origin if url.startswith('http://engine/') else self.http
        async with client.get(url,allow_redirects=False,trace_request_ctx=row,headers={'Accept-Encoding':'identity'}) as r:
            if url.startswith('https://'):
                print(json.dumps(dict(event='pin_headers',kind=self.event,status=r.status,
                    ms=round((time.monotonic()-row.pop('t'))*1000,2),**row)),flush=True)
            if r.status!=200:
                raise ValueError('http_'+str(r.status))
            buf=bytearray()
            async for chunk in r.content.iter_chunked(65536):
                buf.extend(chunk)
                self.inspect_prefix(url,r,buf)
                if len(buf)>limit: raise ValueError('size')
        return bytes(buf)

    async def convert(self,buf,remote):
        async with self.decode:
            task=asyncio.create_task(asyncio.to_thread(logo,buf,remote,self.size,self.quality))
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                await asyncio.gather(task,return_exceptions=True)
                raise

    def lead(self,cid):
        return self.delay

    def accepted(self,cid,item):
        return self.accept(item)

    async def race(self,cid):
        t=time.monotonic()
        tasks={}
        errors={}
        winner='none'
        def start(src):
            tasks[asyncio.create_task(self.fetch(cid,src))]=src
        try:
            start('kubo')
            await asyncio.wait(tasks,timeout=self.lead(cid))
            pending=set(tasks)
            while pending:
                for j in list(pending):
                    if not j.done(): continue
                    pending.remove(j)
                    try:
                        data=self.accepted(cid,j.result())
                    except Exception as e:
                        errors[tasks[j]]=str(e) if type(e)==ValueError and re.fullmatch('[a-z0-9_]{1,40}',str(e)) else type(e).__name__
                        continue
                    winner=tasks[j]
                    self.cache[cid]=data
                    self.used+=len(data)
                    while len(self.cache)>self.capacity or self.used>32*1024*1024:
                        self.used-=len(self.cache.popitem(last=False)[1])
                    return data,winner
                if len(tasks)==1 and not errors.get('pinata') and self.budget.take():
                    start('pinata')
                    pending.add(next(reversed(tasks)))
                elif len(tasks)==1:
                    errors['pinata']='budget'
                    if pending:
                        await asyncio.wait(pending)
                    continue
                if pending:
                    await asyncio.wait(pending,return_when=asyncio.FIRST_COMPLETED)
            return None,winner
        finally:
            for j in tasks: j.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            self.jobs.pop(cid,None)
            print(json.dumps(dict(event=self.event,cid=cid,winner=winner,pin_attempt=len(tasks)>1,errors=errors,ms=round((time.monotonic()-t)*1000,2))),flush=True)

    async def handle(self,req):
        cid=req.match_info['cid']
        if not valid(cid): raise web.HTTPBadRequest()
        if cid in self.cache:
            self.cache.move_to_end(cid)
            data,src,flight=self.cache[cid],'cache','hit'
        else:
            flight='join'
            if cid not in self.jobs:
                if len(self.jobs)>=8: raise web.HTTPServiceUnavailable()
                self.start_job(cid)
                flight='new'
            data,src=await asyncio.shield(self.jobs[cid])
            if not data: raise web.HTTPBadGateway(headers={'Cache-Control':'no-store'})
        if self.event=='metadata':
            return web.Response(body=data,content_type='application/json',headers={'X-Metadata-Source':src,'X-Metadata-Flight':flight,'X-Content-Type-Options':'nosniff'})
        return web.Response(body=data,content_type='image/webp',headers={'X-Logo-Source':src,'X-Logo-Flight':flight,'Cache-Control':'public, max-age=86400','X-Content-Type-Options':'nosniff'})

    def app(self,meta_delay=None):
        app=web.Application()
        app.cleanup_ctx.append(self.lifecycle)
        app.router.add_get('/logo/{cid}',self.handle,allow_head=False)
        if meta_delay is not None:
            meta=Metadata(self,meta_delay)
            app.cleanup_ctx.append(meta.lifecycle)
            app.router.add_get('/metadata/{cid}',meta.handle,allow_head=False)
        return app

def varint(n):
    buf=bytearray()
    while n>=128:
        buf.append(128|(n&127))
        n>>=7
    return bytes(buf)+bytes([n])

def verified_metadata(cid,data):
    parsed=decode_cid(cid)
    block=data
    if parsed[0]==112:
        # Canonical, single-node UnixFS File. Never treat a file digest as a DAG-PB root.
        size=varint(len(data))
        unixfs=b'\x08\x02\x12'+size+data+b'\x18'+size
        block=b'\x0a'+varint(len(unixfs))+unixfs
    if not verify_block(parsed,block):
        raise ValueError('cid_mismatch_or_unsupported_dag')
    try:
        obj=json.loads(data.decode('utf-8'))
    except (ValueError,RecursionError):
        raise ValueError('invalid_json') from None
    if not isinstance(obj,dict):
        raise ValueError('not_object')
    ref=obj.get('image')
    if isinstance(ref,str) and len(ref)<=4096:
        image,path=split_ipfs_ref(ref.split('?',1)[0].split('#',1)[0])
        if image and not path and valid(image):
            return image
    return ''

class Metadata(Gateway):
    event='metadata'

    def __init__(self,images,delay):
        super().__init__(images.urls['kubo'],images.urls['pinata'],delay)
        self.images=images
        self.budget=images.budget

    async def lifecycle(self,app):
        self.http=self.images.http
        yield
        await self.stop_jobs()

    async def fetch(self,cid,src):
        data=await self.download(self.urls[src]+'/ipfs/'+cid,1<<20)
        image=await asyncio.to_thread(verified_metadata,cid,data)
        return data,image

    def accept(self,result):
        data,image=result
        if image and image not in self.images.cache and len(self.images.jobs)<6:
            self.images.start_job(image)
        return data


if __name__=='__main__':
    host=os.environ['PINATA_HOST']
    if not re.fullmatch(r'[a-z0-9-]+\.mypinata\.cloud',host): raise ValueError('host')
    gw=Gateway(endpoint(os.environ['IPFS_GATEWAY']),'https://'+host,float(os.getenv('LOGO_DELAY_MS','50'))/1000,rpm=int(os.getenv('PINATA_RPM','60')))
    enabled=os.getenv('LOGO_METADATA','0')
    if enabled not in ('0','1'): raise ValueError('LOGO_METADATA')
    delay=float(os.getenv('METADATA_DELAY_MS','25'))/1000 if enabled=='1' else None
    web.run_app(gw.app(delay),host='127.0.0.1',port=int(os.getenv('LOGO_PORT','30900')),access_log=None)
