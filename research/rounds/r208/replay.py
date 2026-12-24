import asyncio,aiohttp,sys,os,tempfile,subprocess,time,json,hashlib,base64,socket
from pathlib import Path
root=Path(__file__).resolve().parents[3]
d=root/'runs/r208'
cases=[s.split() for s in Path(__file__).with_name('cases.txt').read_text().splitlines()]
assert len({x[1] for x in cases})==42
for _,c,_,_ in cases: assert base64.b32decode(c[1:].upper()+'======')[:4]==bytes.fromhex('01701220')
async def arm(name):
    fast=name!='native'
    port=30881 if not fast else 28080
    gateway=30880 if fast else 30881
    for p in ([30501,30880,28080] if fast else [30502,30881]):
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            sock.bind(('127.0.0.1',p))
    out=d/name
    out.mkdir()
    procs=[]
    def start(binary,args,wd,**env):
        with (out/(binary+'.log')).open('w') as f:
            procs.append(subprocess.Popen([d/('guarded-bin' if name=='guarded' and binary=='acceleratord' else binary),*args],cwd=wd,env=dict(os.environ,**env),stdout=f,stderr=f))
    with tempfile.TemporaryDirectory(dir=out) as wd:
        try:
            start('ab-kubo',[] if fast else ['control'],wd)
            if fast:
                start('acceleratord',['-socket',wd+'/e.sock','-kubo','http://127.0.0.1:30501','-gateway','http://127.0.0.1:30880','-gateway-port','28080'],wd,GATEWAY_BIND='127.0.0.1',GATEWAY_MAX_FILE_MB='8',ENABLE_DAG_BATCH='1' if name.startswith('batch') or name=='guarded' else '0',ENABLE_FILEBASE_FALLBACK='0')
            await asyncio.sleep(11)
            assert all(p.poll()==None for p in procs)
            sem=asyncio.Semaphore(2)
            async with aiohttp.ClientSession(auto_decompress=False,headers={'Accept-Encoding':'identity'}) as http:
                async def one(i,x):
                    g,c,_,_=x
                    async with sem:
                        t=time.monotonic()
                        r=dict(i=i,g=g,c=c,arm=name)
                        try:
                            async with http.get(f'http://127.0.0.1:{port}/ipfs/{c}',allow_redirects=False,timeout=aiohttp.ClientTimeout(total=10,ceil_threshold=20)) as res:
                                r.update(status=res.status,winner=res.headers.get('X-Accelerator-Winner','native'),direct=res.headers.get('X-Accelerator-Bitswap'),typ=res.headers.get('Content-Type',''),headers_ms=round(1000*(time.monotonic()-t)))
                                res.raise_for_status()
                                assert res.status==200
                                b=bytearray()
                                async for chunk in res.content.iter_chunked(65536):
                                    b.extend(chunk)
                                    if len(b)>16<<20: raise ValueError('oversize')
                                r.update(ms=round(1000*(time.monotonic()-t)),size=len(b),sha=hashlib.sha256(b).hexdigest())
                                (Path(wd)/c).write_bytes(b)
                        except Exception as e:r.update(error=type(e).__name__,ms=round(1000*(time.monotonic()-t)))
                        with (out/'results.jsonl').open('a') as f:print(json.dumps(r),file=f)
                await asyncio.gather(*(one(i,x) for i,x in enumerate(cases,1) if name in ('native','batch','guarded') or x[0]=='F'))
                async def check(c):
                    async with sem:
                        try:
                            async with http.get(f'http://127.0.0.1:{gateway}/ipfs/{c}?format=raw',headers={'Accept':'application/vnd.ipld.raw','Cache-Control':'only-if-cached'},timeout=aiohttp.ClientTimeout(total=3)) as res:
                                assert res.status==200
                                b=await res.read()
                                assert hashlib.sha256(b).digest()==base64.b32decode(c[1:].upper()+'======')[4:]
                                (out/(c+'.root')).write_bytes(b)
                                (out/(c+'.body')).write_bytes((Path(wd)/c).read_bytes())
                        except Exception as e: print('root',name,c,type(e).__name__,flush=True)
                await asyncio.gather(*(check(c) for _,c,_,_ in cases if (Path(wd)/c).exists()))
        finally:
            for p in procs:
                if p.poll()==None:p.terminate()
            for p in procs:
                try:p.wait(timeout=7)
                except subprocess.TimeoutExpired:p.kill();p.wait()
    print(name,'done',flush=True)
for name in sys.argv[1:]:asyncio.run(arm(name))
