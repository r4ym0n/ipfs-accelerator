import ab,asyncio,aiohttp,subprocess,os,tempfile,time,sys,io,hashlib,json,socket
from PIL import Image
from logo import verified_metadata
os.environ['BSC_WSS']='wss://bsc-rpc.publicnode.com'
def emit(**kw):print(json.dumps(kw),flush=True)
def ms(t):return round((time.monotonic()-t)*1000,2)
async def main():
    rows=[json.loads(l) for l in open(os.environ['BASELINE_LOG']) if '"label":"first' in l]
    assert len(rows)==48,len(rows)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10,ceil_threshold=11)) as client:
        async def arm(url):
            t=time.monotonic()
            try:
                async with client.get(url,allow_redirects=False) as r:
                    if r.status!=200:return dict(error=r.status)
                    b=await r.read()
                    with Image.open(io.BytesIO(b)) as im:
                        im.load()
                        return dict(ms=ms(t),size=len(b),fmt=im.format,dim=im.size,kind=r.headers.get("X-Content-Kind"),winner=r.headers.get("X-Accelerator-Winner"),flight=r.headers.get("X-Accelerator-Flight"))
            except Exception as e:return dict(error=type(e).__name__)
        sem=asyncio.Semaphore(4)
        async def one(row):
            async with sem:
                cid=row['cid']
                a,b=await asyncio.gather(arm("http://127.0.0.1:30881/ipfs/"+cid),arm("http://127.0.0.1:30902/ipfs/"+cid))
                h=await arm("http://127.0.0.1:30902/ipfs_v2/"+cid) if b.get('kind')=='logo' else {}
                emit(cid=cid,label=row['label'],A=a,B=b,hit=h)
        tasks=[]
        for row in rows:
            tasks.append(asyncio.create_task(one(row)))
            await asyncio.sleep(2.05)
        await asyncio.gather(*tasks)
if any(os.path.exists(f) for f in ['server.log','A.log','B.log','go.log']): raise ValueError('use empty directory')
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
                 PINATA_HOST=os.environ['PINATA_HOST'],IPFS_ACCELERATION_MODE='aggressive',GATEWAY_BIND='127.0.0.1')
        procs.append(subprocess.Popen([os.environ['ACCELERATORD'],'-socket',env['ACCELERATOR_SOCKET'],'-kubo','http://127.0.0.1:30501','-gateway',env['IPFS_GATEWAY'],'-gateway-port','30902'],env=env,stdout=open('go.log','w'),stderr=subprocess.STDOUT))
        procs.append(subprocess.Popen([sys.executable,os.environ['UNIFIED_SCRIPT']],env=env,stdout=open('server.log','w'),stderr=subprocess.STDOUT))
        time.sleep(10)
        assert all(p.poll() is None for p in procs)
        asyncio.run(main())
    finally:
        for p in reversed(procs):p.terminate()
        for p in procs:p.wait(12)
