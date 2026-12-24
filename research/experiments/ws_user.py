"""Prospective WS user benchmark. The user path has no access to fetchd state."""
import asyncio, concurrent.futures as cf, contextlib, hashlib, http.client, json
import os, queue, sys, tempfile, threading, time
from pathlib import Path
from types import SimpleNamespace

import websockets
from live_compare import ROOT, nodes, fetchd
from dagrelay import binary
import pump_chain

def root(ref):
    if not isinstance(ref,str):return ''
    c,p=fetchd.split_ipfs_ref(ref)
    if c and not p:
        try:binary(c);return c
        except (ValueError,OverflowError,KeyError):pass
    return ''

def user(arm,gw,event,log,detail=False):
    t0=event['t0']
    r=dict(arm=arm,token=event['token'],t0=t0,meta=event['meta'],ok=False)
    def elapsed():return round((time.time()-t0)*1000,3)
    def get(role,c,limit):
        r['step']=role
        r[role+'_start']=elapsed()
        left=10-(time.time()-t0)
        if left<=0:raise TimeoutError()
        conn=http.client.HTTPConnection(gw.removeprefix('http://'),timeout=left)
        try:
            conn.request('GET','/ipfs/'+c)
            res=conn.getresponse()
            if detail:r[role+'_headers']=elapsed()
            r[role+'_hot']=res.getheader('X-Lab-Root-Hot')
            r[role+'_status']=res.status
            r[role+'_flight']=res.getheader('X-Lab-Flight')
            for field in ('age','written'):
                r[role+'_'+field]=int(res.getheader('X-Lab-'+field) or 0)
            if res.status!=200:raise ValueError('http')
            expected=res.length
            if detail:
                first=res.read(1)
                r[role+'_first']=elapsed()
                data=first+res.read(limit)
                if role=='logo':
                    r['format']=next((n for sig,n in ((b'\x89PNG','png'),(b'\xff\xd8','jpeg'),(b'GIF8','gif'),(b'RIFF','webp'),(b'BM','bmp')) if data.startswith(sig)),'other')
                    if r['format']=='png' and len(data)>=24:r['pixels']=[int.from_bytes(data[j:j+4],'big') for j in (16,20)]
            else:data=res.read(limit+1)
            if len(data)>limit or not data or expected not in (None,len(data)):raise ValueError('size')
            r[role+'_end']=elapsed()
            r[role+'_sha']=hashlib.sha256(data).hexdigest()
            r[role+'_bytes']=len(data)
            if r[role+'_end']>10000:raise TimeoutError()
            return data
        finally:conn.close()
    try:
        if not r['meta']:raise ValueError('unsupported_meta')
        data=get('metadata',r['meta'],1<<20)
        r['step']='parse'
        obj=json.loads(data)
        ref=obj.get('image') if isinstance(obj,dict) else None
        c=root(ref)
        if not c:raise ValueError('unsupported_image' if ref else 'no_image')
        r['image']=c
        data=get('logo',c,5<<20)
        if not fetchd.looks_like_image(data):raise ValueError('not_image')
        r['ok']=True
    except Exception as e:
        r['error']=str(e) if type(e)==ValueError and str(e) in ('http','size','unsupported_meta','unsupported_image','no_image','not_image') else type(e).__name__
    finally:
        r['total']=elapsed()
        log(kind='user',**r)

async def signals(ingest,log):
    async def ws_feed(name,url):
        backoff=3
        while True:
            try:
                async with websockets.connect(url,open_timeout=7,max_size=2<<20) as ws:
                    await ws.send(json.dumps({'method':'subscribeNewToken'}))
                    log(kind='connected',source=name)
                    async for raw in ws:
                        backoff=3
                        t=time.time()
                        d=json.loads(raw)
                        if not isinstance(d,dict):continue
                        if isinstance(d.get('data'),dict):d=d['data']
                        if d.get('txType') not in (None,'create'):continue
                        if d.get('mint'):
                            ingest(name,t,d['mint'],d.get('uri') or d.get('metadataUri'),d.get('image'))
            except Exception as e:
                status=getattr(getattr(e,'response',None),'status_code',None)
                log(kind='feed_error',source=name,error=type(e).__name__,status=status)
                if status in (401,403,429):return
            await asyncio.sleep(backoff)
            backoff=min(backoff*2,60)
    async def chord():
        while True:
            try:
                items=await asyncio.to_thread(fetchd.json_get,fetchd.CHORD+'/v1/chains/solana/tokens?sort=new&limit=100',7)
                t=time.time()
                for d in items.get('tokens',[]):
                    if d.get('token'):ingest('Chord',t,d['token'],None,d.get('image'))
                log(kind='poll',source='Chord',n=len(items.get('tokens',[])))
            except Exception as e:log(kind='feed_error',source='Chord',error=type(e).__name__)
            await asyncio.sleep(10)
    if '--pumpdev-only' in sys.argv:
        return await ws_feed('PumpDev','wss://pumpdev.io/ws')
    await asyncio.gather(ws_feed('PumpDev','wss://pumpdev.io/ws'),ws_feed('PumpPortal','wss://pumpportal.fun/api/data'),chord())

def main(seconds,swap):
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1')
    (ROOT/'runs').mkdir(exist_ok=True)
    run=Path(tempfile.mkdtemp(dir=ROOT/'runs',prefix='ws-'))
    print(run,flush=True)
    out=open(run/'events.jsonl','x')
    mutex=threading.Lock()
    def log(**r):
        with mutex:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
    with contextlib.ExitStack() as stack:
        hint=os.getenv('LAB_HINT')=='1'
        if hint and os.getenv('LAB_P0')!='1':raise ValueError('LAB_HINT requires LAB_P0')
        demand='--demand-control' in sys.argv
        if demand and not hint:raise ValueError('demand control needs LAB_HINT=1 for identical accelerators')
        delta='--chord-delta' in sys.argv
        log(kind='benchmark',p0=os.getenv('LAB_P0')=='1',hint=hint,delta=delta,pumpdev_only='--pumpdev-only' in sys.argv,demand_control=demand)
        order=['cold','base','merged']
        if swap:order.reverse()
        arms=nodes(stack,run,log,order)
        # Count HTTP statuses, including losing races, without storing URLs or response bodies.
        http_get=fetchd.http_get
        paused={}
        pause_lock=threading.Lock()
        def observed(url,*a,**kw):
            idx=next((i for i,g in enumerate(fetchd.DEFAULT_FALLBACK_GATEWAYS.split(',')) if url.startswith(g.rstrip('/')+'/')),None)
            if idx is not None:
                with pause_lock:
                    if time.monotonic()<paused.get(idx,0):
                        log(kind='cooldown',idx=idx)
                        return fetchd.FetchResult(0,b'',0,'cooldown')
            result=http_get(url,*a,**kw)
            if idx is not None:
                log(kind='upstream',idx=idx,status=result.status)
                if result.status==429:
                    with pause_lock:paused[idx]=time.monotonic()+60
            return result
        fetchd.http_get=observed
        queues={}
        for name,(args,store,node,guard) in arms.items():
            if name=='cold' or (demand and name=='base'):continue
            q=queues[name]=queue.Queue(500)
            args.retry_fast=[.5,1,2,4,8];args.retry_max=2;args.retry_delay=15
            old=store.token_done
            def done(cand,key,status,*a,orig=old,arm=name,**kw):
                orig(cand,key,status,*a,**kw)
                log(kind='warm',arm=arm,token=cand.token,source=cand.source,status=status,
                    attempt=cand.attempt,meta=kw.get('meta_cid'),image=kw.get('cid'),ready=kw.get('ready_ms'))
            store.token_done=done
            for _ in range(4):threading.Thread(target=fetchd.worker,args=(q,args,store),daemon=True).start()
        known=set()
        initial_chord=set()
        first_poll=None
        cfg=arms['merged'][0]
        early=fetchd.EarlyRoots(cfg.accelerator_socket,cfg.ipfs_api)
        offered=set()
        def ingest(name,t,mint,uri,img):
            nonlocal first_poll
            c=root(uri);i=root(img)
            if delta and name=='Chord':
                if first_poll is None:first_poll=t
                if first_poll==t:
                    initial_chord.add((mint,i))
                    log(kind='snapshot',source=name,token=mint,image=i)
                    return
                if (mint,i) in initial_chord:return
            if (name,mint) in known:return
            known.add((name,mint))
            if hint and name in ('PumpDev','PumpPortal'):
                for ref,meta in ((i,False),(c,True)):
                    if ref and ref not in offered:
                        offered.add(ref)
                        accepted=early.offer(ref,meta)
                        log(kind='hint',token=mint,meta=meta,accepted=accepted,delay_ms=(time.time()-t)*1000)
            log(kind='signal',source=name,t0=t,token=mint,meta=c,image=i)
            if not (c or i):return
            cand=fetchd.Candidate(name,'solana',mint,mint,'',metadata_ref=c,image_ref=i,seen_ms=int(t*1000))
            for k,q in queues.items():fetchd.emit_candidate(q,arms[k][1],name,cand)
        threading.Thread(target=lambda:asyncio.run(signals(ingest,log)),daemon=True).start()
        time.sleep(10)
        seen=set()
        # Run on-chain decoding on its own event loop. Never send these events to preheaters.
        with cf.ThreadPoolExecutor(48) as pool:
            tasks=[]
            def emit(**x):
                if 'token' not in x:
                    log(kind='chain',**x)
                    return
                if x['token'] in seen:return
                seen.add(x['token'])
                log(kind='request',**x)
                for k in order:tasks.append(pool.submit(user,k,arms[k][0].ipfs_gateway,x,log))
            pump_chain.emit=emit
            for attempt in range(3):
                try:
                    asyncio.run(pump_chain.run(seconds,'api.mainnet.solana.com'))
                    break
                except Exception as exc:
                    log(kind='subscription_failure',error=type(exc).__name__,attempt=attempt)
                    if seen or attempt==2:raise
                    time.sleep(4*(attempt+1))
            for f in tasks:f.result()
        time.sleep(3)
        log(kind='summary',n=len(seen),depth={k:q.qsize() for k,q in queues.items()},
            counters={k:arms[k][1].snapshot()['counters'] for k in queues})
    log(kind='end',n=len(seen))

if __name__=='__main__':main(int(sys.argv[1]),'--swap' in sys.argv)
