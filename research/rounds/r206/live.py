import ab,asyncio,aiohttp,subprocess,os,tempfile,time,sys,io,hashlib,json,socket
from PIL import Image
from logo_feed import LogoFeed
warm=LogoFeed(30902)
from logo import verified_metadata
os.environ.setdefault('BSC_WSS','wss://bsc-rpc.publicnode.com')
def emit(**kw):print(json.dumps(kw),flush=True)
def ms(t):return round((time.monotonic()-t)*1000,2)
async def get(url,limit):
    async with http.get(url,allow_redirects=False) as r:
        if r.status!=200:raise ValueError('http_'+str(r.status))
        b=bytearray()
        async for chunk in r.content.iter_chunked(65536):
            b.extend(chunk)
            if len(b)>limit:raise ValueError('size')
        return bytes(b),r.headers.get('X-Metadata-Source') or r.headers.get('X-Logo-Source'),r.headers.get('X-Logo-Flight') or r.headers.get('X-Metadata-Flight')
def decode(b,thumb):
    with Image.open(io.BytesIO(b)) as im:
        im.load()
        if thumb and (im.format!='WEBP' or max(im.size)>240):raise ValueError('format')
async def run_arm(cid,t,thumb):
    d={'stage':'meta'}
    base='http://127.0.0.1:30902' if thumb else 'http://127.0.0.1:30881'
    async def fetch():
        b,src,mflight=await get(base+('/metadata/' if thumb else '/ipfs/')+cid,1<<20)
        image=verified_metadata(cid,b)
        d.update(meta_ms=ms(t),meta_source=src,meta_flight=mflight,sha=hashlib.sha256(b).hexdigest(),image=image,stage='image')
        if not image:raise ValueError('unsupported_ref')
        b,src,flight=await get(base+('/logo/' if thumb else '/ipfs/')+image,16<<20)
        await asyncio.to_thread(decode,b,thumb)
        d.update(ms=ms(t),size=len(b),source=src,flight=flight,stage='done')
    try:await asyncio.wait_for(fetch(),max(.01,10-(time.monotonic()-t)))
    except Exception as e:d.update(error=str(e) if type(e)==ValueError else type(e).__name__,elapsed=ms(t))
    return d
class Live(ab.Benchmark):
    seq=0
    async def pair(self,cid,start,reverse):
        seq=self.seq
        self.seq+=1
        gap=(0,500,1000)[seq%3]
        offered=warm.offer(cid)
        event=start
        if gap:
            await asyncio.sleep(max(0,gap/1000-(time.monotonic()-event)))
        start=time.monotonic()
        offset=round((start-event)*1000,2)
        order=[True,False] if reverse else [False,True]
        arms=dict(zip(order,await asyncio.gather(*(run_arm(cid,start,b) for b in order))))
        self.pairs.append((arms[False],arms[True]))
        emit(event='pair',seq=seq,gap=gap,offset=offset,offered=offered,cid=cid,A=arms[False],B=arms[True])
async def main():
    global http
    async with aiohttp.ClientSession() as http:
        obj=Live(('A','B'),int(sys.argv[1]),10)
        feed=asyncio.create_task(obj.listen())
        try:
            await asyncio.wait_for(obj.ready.wait(),20)
            await asyncio.wait([feed],timeout=obj.seconds)
            if feed.done():feed.result()
        finally:
            active=not feed.done() and obj.ready.is_set()
            feed.cancel()
            await asyncio.gather(feed,return_exceptions=True)
            await asyncio.gather(*obj.pending)
            emit(active=active,unique=len(obj.seen),tested=len(obj.pairs),skipped=dict(obj.counts))
if not 1<=int(sys.argv[1])<=7200:raise ValueError('duration')
if any(os.path.exists(f) for f in ['server.log','A.log','B.log']):raise ValueError('use a new run directory')
for port in [30501,30502,30880,30881,30902]:
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        s.bind(('127.0.0.1',port))
with tempfile.TemporaryDirectory() as tmp:
    procs=[]
    try:
        for arm in ['A','B']:
            path=tmp+'/'+arm
            os.mkdir(path)
            procs.append(subprocess.Popen([os.path.abspath(os.environ['AB_KUBO'])]+(['control'] if arm=='A' else []),cwd=path,stdout=open(arm+'.log','w'),stderr=subprocess.STDOUT))
        procs.append(subprocess.Popen([sys.executable,os.path.abspath(os.environ['LOGO_SCRIPT'])],env=dict(os.environ,IPFS_GATEWAY='http://127.0.0.1:30880',PINATA_HOST=os.environ['PINATA_HOST'],LOGO_METADATA='1',PINATA_RPM='30',LOGO_PORT='30902'),stdout=open('server.log','w')))
        time.sleep(10)
        assert all(p.poll() is None for p in procs)
        asyncio.run(main())
    finally:
        for p in reversed(procs):p.terminate()
        for p in procs:p.wait(12)
