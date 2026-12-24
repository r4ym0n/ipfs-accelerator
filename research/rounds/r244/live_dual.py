"""Live direct-peer retry comparison for initially unavailable metadata."""
import asyncio,base64,http.client,json,os,subprocess,sys,threading,time,urllib.parse,urllib.request
sys.path.insert(0,'services/fetchd/src');sys.path.insert(0,'services/field');sys.path.insert(0,'research/rounds/r128');sys.path.insert(0,'research/rounds/r129')
import fetchd,probe,service,websockets

IMAGE='ipfs/kubo:v0.39.0'
LOCK=threading.Lock()
OUT=None
ACTIVE=threading.Semaphore(4)
WORKERS=[]

def emit(row):
    with LOCK:
        OUT.write(json.dumps(row,sort_keys=True,separators=(',',':'))+'\n')
        OUT.flush()

def run_cmd(*args):
    return subprocess.run(args,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)

def wait_api(api,secs=10):
    end=time.time()+secs
    while time.time()<end:
        try:
            urllib.request.urlopen(urllib.request.Request(api+'/api/v0/id',data=b''),timeout=.5).read()
            return True
        except Exception:
            time.sleep(.1)
    return False

def start_node(name,port):
    run_cmd('docker','rm','-f',name)
    subprocess.run(['docker','run','-d','--rm','--name',name,'-p',f'127.0.0.1:{port}:5001',IMAGE],check=True,stdout=subprocess.DEVNULL)
    api=f'http://127.0.0.1:{port}'
    if not wait_api(api):
        raise RuntimeError(name+' not ready')
    return api

def parse_cid(ref):
    cid,tail=fetchd.split_ipfs_ref(ref or '')
    if tail or not fetchd.supported_root(cid):
        return ''
    return cid

def extract_image(body):
    try:
        obj=json.loads(body)
    except (ValueError,TypeError,RecursionError):
        return '', 'not_json'
    if not isinstance(obj,dict):
        return '', 'not_object'
    ref=obj.get('image') or obj.get('imageUri') or obj.get('image_uri')
    if not isinstance(ref,str):
        return '', 'missing_image'
    cid=service.root(ref)
    return cid, '' if cid else 'unsupported_image_ref'

def verify_raw(cid,body):
    parsed=fetchd.decode_cid(cid)
    return bool(parsed and parsed[0]==fetchd.CODEC_RAW and fetchd.verify_block(parsed,body))

def local_block(api,cid):
    return fetchd.ipfs_api(api,'block/get?arg='+urllib.parse.quote(cid,safe=''),timeout=2)

def local_image(api,cid,timeout=8):
    query=urllib.parse.urlencode({'arg':cid,'length':fetchd.MAX_IMAGE_BYTES+1})
    body=fetchd.ipfs_api(api,'cat?'+query,timeout=timeout)
    complete=len(body)<=fetchd.MAX_IMAGE_BYTES
    return body,complete,fetchd.looks_like_image(body)

def engine_path(api,sock,cid,t0,mint):
    row={'kind':'path','path':'engine_retry','mint':mint,'cid':cid,'attempts':0}
    errors=[]
    warm=None
    deadline=min(t0+10,time.monotonic()+10)
    while time.monotonic()<deadline and warm is None:
        row['attempts']+=1
        one=time.monotonic()
        try:
            warm=fetchd.direct_warm(sock,api,cid,fetchd.MAX_META_BYTES,3,'solana')
        except Exception as e:
            errors.append({'n':row['attempts'],'ms':round((time.monotonic()-t0)*1000,2),'error':str(e) or type(e).__name__})
            time.sleep(.3)
    if warm is None:
        row['meta_error']='retry_exhausted'
        row['errors']=errors[-4:]
        emit(row)
        return
    row['meta_ms']=round((time.monotonic()-t0)*1000,2)
    row['meta_peer']=warm.winner
    row['errors']=errors[-4:]
    try:
        block=local_block(api,cid)
        row['meta_verified']=verify_raw(cid,block)
        kind,image=probe.classify(block)
        row['block_kind']=kind
        if image:
            row['image_cid']=image
            row['image_cid_ms']=row['meta_ms']
            try:
                iwarm=fetchd.direct_warm(sock,api,image,fetchd.MAX_IMAGE_BYTES,8,'solana')
                body,complete,signature=local_image(api,image)
                row['image_bytes']=len(body)
                row['image_complete']=complete
                row['image_signature']=signature
                if complete and signature:
                    row['image_ready_ms']=round((time.monotonic()-t0)*1000,2)
                    row['image_peer']=iwarm.winner
                else:
                    row['image_error']='incomplete_or_not_image'
            except Exception as e:
                row['image_error']=str(e) or type(e).__name__
        else:
            row['image_error']='no_ipfs_image'
    except Exception as e:
        row['meta_error']=str(e) or type(e).__name__
    emit(row)

def control_path(api,cid,t0,mint):
    row={'kind':'path','path':'kubo','mint':mint,'cid':cid}
    try:
        block=fetchd.ipfs_api(api,'block/get?arg='+urllib.parse.quote(cid,safe=''),timeout=8)
        row['meta_ms']=round((time.monotonic()-t0)*1000,2)
        row['meta_verified']=verify_raw(cid,block)
        kind,image=probe.classify(block)
        row['block_kind']=kind
        if image:
            row['image_cid']=image
            row['image_cid_ms']=row['meta_ms']
            try:
                body,complete,signature=local_image(api,image)
                row['image_bytes']=len(body)
                row['image_complete']=complete
                row['image_signature']=signature
                if complete and signature:
                    row['image_ready_ms']=round((time.monotonic()-t0)*1000,2)
                else:
                    row['image_error']='incomplete_or_not_image'
            except Exception as e:
                row['image_error']=type(e).__name__
        else:
            row['image_error']='no_ipfs_image'
    except Exception as e:
        row['meta_error']=type(e).__name__
    emit(row)

def http_path(host,label,cid,t0,mint):
    row={'kind':'path','path':label,'mint':mint,'cid':cid}
    try:
        r=fetchd.http_get(host+'/ipfs/'+cid,timeout=6,max_bytes=fetchd.MAX_META_BYTES)
        row['meta_status']=r.status
        row['meta_error']=r.error
        if r.status!=200 or not r.body:
            emit(row);return
        row['meta_ms']=round((time.monotonic()-t0)*1000,2)
        row['meta_bytes']=len(r.body)
        row['meta_verified']=verify_raw(cid,r.body)
        image,err=extract_image(r.body)
        if not image:
            row['image_error']=err
            emit(row);return
        row['image_cid']=image
        row['image_cid_ms']=row['meta_ms']
        ir=fetchd.http_get(host+'/ipfs/'+image,timeout=8,max_bytes=fetchd.MAX_IMAGE_BYTES)
        row['image_status']=ir.status
        row['image_error']=ir.error
        if ir.status==200 and ir.body:
            row['image_bytes']=len(ir.body)
            row['image_complete']=not ir.error
            row['image_signature']=fetchd.looks_like_image(ir.body)
            if row['image_signature']:
                row['image_ready_ms']=round((time.monotonic()-t0)*1000,2)
            elif not ir.error:
                row['image_error']='not_image'
    except Exception as e:
        row['meta_error']=type(e).__name__
    emit(row)

def measure(event,api,control,sock):
    with ACTIVE:
        t0=event['t0']
        cid=event['cid']
        mint=event['mint']
        emit({'kind':'measure_start','t':time.time(),'mint':mint,'cid':cid,'codec':fetchd.decode_cid(cid)[0]})
        threads=[
            threading.Thread(target=engine_path,args=(api,sock,cid,t0,mint),daemon=True),
            threading.Thread(target=control_path,args=(control,cid,t0,mint),daemon=True),
            threading.Thread(target=http_path,args=('https://pump.mypinata.cloud','pump_pinata',cid,t0,mint),daemon=True),
        ]
        for x in threads:x.start()
        for x in threads:x.join()

async def feed(url,source,queue,end):
    try:
        async with websockets.connect(url,open_timeout=8,ping_interval=20,ping_timeout=20,max_size=2<<20) as ws:
            await ws.send(json.dumps({'method':'subscribeNewToken'}))
            while time.monotonic()<end:
                try:raw=await asyncio.wait_for(ws.recv(),timeout=max(1,end-time.monotonic()))
                except asyncio.TimeoutError:break
                try:data=json.loads(raw)
                except ValueError:continue
                event=data.get('data') if isinstance(data.get('data'),dict) else data
                if not isinstance(event,dict):
                    continue
                await queue.put((source,event,time.time()))
    except Exception as e:
        emit({'kind':'feed_error','source':source,'error':type(e).__name__,'t':time.time()})

async def listen(seconds,api,control,sock,out):
    global OUT
    OUT=out
    end=time.monotonic()+seconds
    measured={}
    seen_cids=set()
    queue=asyncio.Queue()
    tasks=[
        asyncio.create_task(feed('wss://pumpdev.io/ws','pumpdev',queue,end)),
        asyncio.create_task(feed('wss://pumpportal.fun/api/data','pumpportal',queue,end)),
    ]
    emit({'kind':'subscribed','t':time.time()})
    try:
        while time.monotonic()<end:
            try:source,event,t=await asyncio.wait_for(queue.get(),timeout=max(1,end-time.monotonic()))
            except asyncio.TimeoutError:break
            if event.get('txType') not in (None,'create'):
                continue
            cid=parse_cid(event.get('uri') or event.get('metadataUri'))
            mint=event.get('mint') or event.get('token') or ''
            if not cid or not mint:
                continue
            key=mint
            if key in measured:
                first=measured[key]
                if first['source']!=source:
                    emit({'kind':'source_duplicate','t':t,'mint':mint,'cid':cid,'first_source':first['source'],
                          'duplicate_source':source,'first_t':first['t'],'lag_ms':round((t-first['t'])*1000,2)})
                continue
            measured[key]={'source':source,'t':t}
            row={'kind':'create','t':t,'mint':mint,'cid':cid,'uri_kind':'ipfs','source':source,
                 'signature':event.get('signature')}
            if cid in seen_cids:
                row['kind']='measure_skip';row['reason']='reused_cid'
                emit(row);continue
            seen_cids.add(cid)
            if not ACTIVE._value:
                row['kind']='measure_skip';row['reason']='active_cap'
                emit(row);continue
            emit(row)
            worker=threading.Thread(target=measure,args=(dict(mint=mint,cid=cid,t0=time.monotonic()),api,control,sock),daemon=True)
            with LOCK:WORKERS.append(worker)
            worker.start()
    finally:
        for task in tasks:task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)

def main(seconds):
    base=45500
    engine_name='r244-dual-engine';control_name='r244-dual-control'
    sock='/tmp/r244-dual.sock'
    procs=[]
    os.makedirs('runs/r244',exist_ok=True)
    try:
        api=start_node(engine_name,base+1)
        control=start_node(control_name,base+2)
        proc=subprocess.Popen(['bin/acceleratord','-socket',sock,'-kubo',api],stdout=open('runs/r244/live-dual-engine.log','w'),stderr=subprocess.STDOUT)
        procs.append(proc)
        for _ in range(100):
            if os.path.exists(sock):break
            time.sleep(.05)
        time.sleep(8)
        with open('runs/r244/live-dual.jsonl','w') as out:
            global OUT
            OUT=out
            emit({'kind':'start','t':time.time(),'seconds':seconds})
            asyncio.run(listen(seconds,api,control,sock,out))
            deadline=time.monotonic()+35
            with LOCK:workers=list(WORKERS)
            for worker in workers:
                worker.join(max(0,deadline-time.monotonic()))
            unfinished=sum(worker.is_alive() for worker in workers)
            if unfinished:
                emit({'kind':'warning','reason':'measurement_threads_unfinished','count':unfinished})
            emit({'kind':'end','t':time.time()})
    finally:
        for p in procs:
            if p.poll() is None:p.terminate()
        for p in procs:
            try:p.wait(2)
            except subprocess.TimeoutExpired:p.kill()
        run_cmd('docker','rm','-f',engine_name)
        run_cmd('docker','rm','-f',control_name)
        try:os.unlink(sock)
        except FileNotFoundError:pass
if __name__=='__main__':
    main(int(sys.argv[1]) if len(sys.argv)>1 else 360)
