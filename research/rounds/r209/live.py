import ab,asyncio,aiohttp,subprocess,os,tempfile,time,sys,io,hashlib,json,socket
from PIL import Image
from logo import verified_metadata
os.environ['BSC_WSS']='wss://bsc-rpc.publicnode.com'
def emit(**kw):print(json.dumps(kw),flush=True)
def ms(t):return round((time.monotonic()-t)*1000,2)
async def get(url,limit):
    async with http.get(url,allow_redirects=False) as r:
        if r.status!=200:raise ValueError('http_'+str(r.status))
        b=bytearray()
        async for chunk in r.content.iter_chunked(65536):
            b.extend(chunk)
            if len(b)>limit:raise ValueError('size')
        return bytes(b),r.headers.get('X-Accelerator-Winner'),r.headers.get('X-Accelerator-Flight')
def decode(b,thumb):
    with Image.open(io.BytesIO(b)) as im:
        im.load()
        if thumb and (im.format!='WEBP' or max(im.size)>240):raise ValueError('format')
async def run_arm(cid,t,thumb):
    d={'stage':'meta'}
    base='http://127.0.0.1:30902' if thumb else 'http://127.0.0.1:30881'
    async def fetch():
        b,src,first=await get(base+('/ipfs_v2/' if thumb else '/ipfs/')+cid,1<<20)
        image=verified_metadata(cid,b)
        d.update(meta_ms=ms(t),meta_source=src,meta_flight=first,sha=hashlib.sha256(b).hexdigest(),image=image,stage='image')
        if not image:raise ValueError('unsupported_ref')
        b,src,flight=await get(base+('/ipfs_v2/' if thumb else '/ipfs/')+image,16<<20)
        await asyncio.to_thread(decode,b,thumb)
        d.update(ms=ms(t),size=len(b),source=src,flight=flight,stage='done')
    try:await asyncio.wait_for(fetch(),max(.01,10-(time.monotonic()-t)))
    except Exception as e:d.update(error=str(e) if type(e)==ValueError else type(e).__name__,elapsed=ms(t))
    return d
class Live(ab.Benchmark):
    async def pair(self,cid,start,reverse):
        order=[True,False] if reverse else [False,True]
        arms=dict(zip(order,await asyncio.gather(*(run_arm(cid,start,b) for b in order))))
        self.pairs.append((arms[False],arms[True]))
        emit(event='pair',cid=cid,A=arms[False],B=arms[True])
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
if not 1<=int(sys.argv[1])<=3600: raise ValueError('duration')
if any(os.path.exists(f) for f in ['server.log','A.log','B.log','go.log']): raise ValueError('use an empty directory')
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
        env=dict(os.environ,UNIFIED_SOCKET=tmp+'/unified.sock',ACCELERATOR_SOCKET=tmp+'/engine.sock',
                 IPFS_GATEWAY='http://127.0.0.1:30880',ENABLE_PINATA='1',PINATA_RPM='30',
                 PINATA_HOST=os.environ['PINATA_HOST'],IPFS_ACCELERATION_MODE='standard',GATEWAY_BIND='127.0.0.1')
        procs.append(subprocess.Popen([os.environ['ACCELERATORD'],'-socket',env['ACCELERATOR_SOCKET'],'-kubo','http://127.0.0.1:30501','-gateway',env['IPFS_GATEWAY'],'-gateway-port','30902'],env=env,stdout=open('go.log','w'),stderr=subprocess.STDOUT))
        procs.append(subprocess.Popen([sys.executable,os.environ['UNIFIED_SCRIPT']],env=env,stdout=open('server.log','w'),stderr=subprocess.STDOUT))
        time.sleep(10)
        assert all(p.poll() is None for p in procs)
        asyncio.run(main())
    finally:
        for p in reversed(procs):p.terminate()
        for p in procs:p.wait(12)
