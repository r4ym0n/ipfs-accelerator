import asyncio,json,time,re,websockets,service
from race import fetch
async def listen(gw,workers,log):
    pending=set()
    seen=set()
    def warm(token,cid,t):
        x=dict(kind='hint',token=token,meta=cid,at=t)
        try:
            image,*_=fetch(gw,cid,True,t+8)
            x.update(image=image,meta_ready=time.time())
            _,sha,*_=fetch(gw,image,False,t+8)
            x.update(done=time.time(),sha=sha)
        except Exception as e:x['error']=type(e).__name__
        finally:log(**x)
    try:
        async with websockets.connect('wss://pumpdev.io/ws',open_timeout=8,close_timeout=2,max_size=2<<20) as ws:
            await ws.send(json.dumps({'method':'subscribeNewToken'}))
            log(kind='feed',at=time.time())
            async for raw in ws:
                t=time.time()
                try:e=json.loads(raw)
                except ValueError:continue
                if not isinstance(e,dict):continue
                if isinstance(e.get('data'),dict):e=e['data']
                k=e.get('mint') or e.get('token')
                c=service.root(e.get('uri') or e.get('metadataUri') or e.get('metadata_uri'))
                if not isinstance(k,str) or not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',k) or e.get('txType') not in (None,'create') or not c or k in seen:continue
                seen.add(k)
                pending={f for f in pending if not f.done()}
                if len(pending)>=8:log(kind='drop',at=t);continue
                pending.add(workers.submit(warm,k,c,t))
    except Exception as exc:log(kind='feed_error',error=type(exc).__name__)
async def run(chain,gw,workers,log,sec):
    task=asyncio.create_task(listen(gw,workers,log))
    try:
        await asyncio.sleep(4)
        await chain.run(sec,'api.mainnet.solana.com',include_http=True)
    finally:
        task.cancel()
        await asyncio.gather(task,return_exceptions=True)
