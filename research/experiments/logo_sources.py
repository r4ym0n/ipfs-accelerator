"""One subscription clock for platform hints, Solana CreateEvent and an independent Kubo reader."""
import asyncio,concurrent.futures as cf,contextlib,http.client,json,os,re,sys,tempfile,threading,time
from pathlib import Path
import websockets
from live_compare import ROOT,nodes
import pump_chain,ws_user

def inspect(d):
    images=set()
    other=set()
    image_fields=set()
    def walk(v,path='',depth=0):
        if depth>10:return
        if isinstance(v,dict):
            for k,x in v.items():
                key=k if re.fullmatch('[A-Za-z_]{1,40}',k) else '_'
                walk(x,path+'.'+key,depth+1)
        elif isinstance(v,list):
            for x in v:walk(x,path+'[]',depth+1)
        elif isinstance(v,str) and len(v)<4096:
            is_image=bool(re.search('image|logo|thumbnail|icon|picture',path,re.I))
            if is_image:image_fields.add(path)
            c=ws_user.root(v)
            if c:(images if is_image else other).add(c)
    walk(d)
    return dict(images=sorted(images),other=sorted(other),fields=sorted(image_fields))

async def feed(name,url,log):
    try:
        async with websockets.connect(url,open_timeout=8,max_size=2<<20) as ws:
            await ws.send(json.dumps({'method':'subscribeNewToken'}))
            log(kind='connected',source=name)
            async for raw in ws:
                t=time.time()
                d=json.loads(raw)
                if not isinstance(d,dict):continue
                event=d['data'] if isinstance(d.get('data'),dict) else d
                mint=event.get('mint') or event.get('token')
                if event.get('txType') not in (None,'create') or not isinstance(mint,str):continue
                if not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',mint):continue
                log(kind='ws',source=name,t0=t,token=mint,meta=ws_user.root(event.get('uri') or event.get('metadataUri')),**inspect(d))
        log(kind='closed',source=name)
    except Exception as e:log(kind='error',source=name,error=type(e).__name__)

async def collect(seconds,log,gw,pool):
    seen=set()
    def emit(**x):
        if 'token' not in x:
            log(kind='subscription',**x)
            return
        if x['token'] in seen:return
        seen.add(x['token'])
        log(kind='chain',**x)
        pool.submit(ws_user.user,'independent',gw,x,log)
    pump_chain.emit=emit
    tasks=[asyncio.create_task(feed(n,u,log)) for n,u in [('PumpDev','wss://pumpdev.io/ws'),('PumpPortal','wss://pumpportal.fun/api/data')]]
    try:
        await asyncio.sleep(3)
        await pump_chain.run(seconds,'api.mainnet.solana.com')
        await asyncio.sleep(5)
    finally:
        for t in tasks:t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)

def main(seconds,tag,fn=collect,early=False):
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1')
    run=Path(tempfile.mkdtemp(dir=ROOT/'runs',prefix=tag+'-'))
    print(run,flush=True)
    lock=threading.Lock()
    with contextlib.ExitStack() as stack:
        out=stack.enter_context(open(run/'events.jsonl','x'))
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        args=nodes(stack,run,log,['demand'])['demand'][0]
        if early:
            from live_compare import fetchd
            submit=fetchd.EarlyRoots(args.accelerator_socket,args.ipfs_api)
            write=log
            sent=set()
            def log(**r):
                write(**r)
                if r['kind']=='ws' and r.get('meta') and r['meta'] not in sent:
                    sent.add(r['meta'])
                    write(kind='warm',token=r['token'],accepted=submit.offer(r['meta']))
        with cf.ThreadPoolExecutor(16) as pool:
            asyncio.run(fn(seconds,log,args.ipfs_gateway,pool))
        log(kind='end',seconds=seconds)
    from logo_metrics import analyze
    with (run/'summary.txt').open('x') as report,contextlib.redirect_stdout(report):
        print('Round',run.name,'seconds',seconds,'early metadata',early)
        analyze(run/'events.jsonl')
if __name__=='__main__':main(int(sys.argv[1]),'logo-ws')
