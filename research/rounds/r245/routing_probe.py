"""Measure first public routing/index visibility for fresh PumpDev metadata CIDs."""
import asyncio,fcntl,json,os,signal,subprocess,sys,threading,time,urllib.error,urllib.parse,urllib.request
sys.path.insert(0,'services/fetchd/src')
import fetchd,websockets

IMAGE='ipfs/kubo:v0.39.0'
PINATA='Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4'
LOCK=threading.Lock()
OUT=None
WORKERS=[]

def locked_output(path):
    out=open(path,'a+')
    try:
        fcntl.flock(out.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:
        out.close()
        raise SystemExit('output in use: '+path)
    out.seek(0);out.truncate()
    return out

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
    binding=f'127.0.0.1:{port}:5001' if port else '127.0.0.1::5001'
    subprocess.run(['docker','run','-d','--rm','--name',name,'-p',binding,IMAGE],check=True,stdout=subprocess.DEVNULL)
    if not port:
        template='{{(index (index .NetworkSettings.Ports "5001/tcp") 0).HostPort}}'
        port=int(subprocess.check_output(['docker','inspect','-f',template,name],text=True).strip())
    api=f'http://127.0.0.1:{port}'
    if not wait_api(api):
        raise RuntimeError(name+' not ready')
    return api

def parse_cid(ref):
    cid,tail=fetchd.split_ipfs_ref(ref or '')
    if tail or not fetchd.supported_root(cid):
        return ''
    return cid

def multihash_key(cid):
    parsed=fetchd.decode_cid(cid)
    return bytes([parsed[1],len(parsed[2])])+parsed[2] if parsed else cid.encode()

def stream_dht(api,cid,timeout=5):
    query=urllib.parse.urlencode({'arg':cid,'timeout':str(timeout)+'s'})
    req=urllib.request.Request(api+'/api/v0/routing/findprovs?'+query,data=b'')
    with urllib.request.urlopen(req,timeout=timeout+2) as resp:
        for raw in resp:
            try:row=json.loads(raw)
            except ValueError:continue
            if row.get('Type')!=4 or not row.get('Responses'):
                continue
            peers=[]
            for item in row['Responses']:
                if item.get('ID'):
                    peers.append({'id':item['ID'],'addrs':len(item.get('Addrs') or [])})
            if peers:
                return peers
    return []

def dht_probe(api,cid,t0,mint):
    row={'kind':'dht_result','mint':mint,'cid':cid,'attempts':0}
    deadline=t0+15
    first=None
    pinata=None
    errors=[]
    while time.monotonic()<deadline and first is None:
        row['attempts']+=1
        started=time.monotonic()
        try:
            peers=stream_dht(api,cid)
            now=time.monotonic()
            if peers:
                first={'ms':round((now-t0)*1000,2),'peers':peers[:8],'peer_count':len(peers),'query_ms':round((now-started)*1000,2)}
                hit=[p for p in peers if p['id']==PINATA]
                if hit:
                    pinata=first.copy()
                    pinata['addrs']=hit[0]['addrs']
        except Exception as e:
            errors.append({'attempt':row['attempts'],'ms':round((time.monotonic()-t0)*1000,2),'error':type(e).__name__})
        if first is None:
            time.sleep(.35)
    if first:
        row['first_provider_ms']=first['ms']
        row['query_ms']=first['query_ms']
        row['providers']=first['peers']
        row['provider_count']=first['peer_count']
        row['pinata_ms']=pinata['ms'] if pinata else None
    else:
        row['timeout_ms']=round((time.monotonic()-t0)*1000,2)
    row['errors']=errors[-3:]
    emit(row)

def indexer_probe(cid,t0,mint):
    row={'kind':'indexer_result','mint':mint,'cid':cid,'attempts':0}
    url='https://cid.contact/cid/'+urllib.parse.quote(cid,safe='')
    deadline=t0+15
    while time.monotonic()<deadline:
        row['attempts']+=1
        started=time.monotonic()
        try:
            req=urllib.request.Request(url,headers={'User-Agent':'ipfs-accelerator-lab/1','Accept':'application/json'})
            with urllib.request.urlopen(req,timeout=3) as resp:
                body=resp.read(65536)
                status=resp.status
                cache=resp.headers.get('X-Cache','')
        except urllib.error.HTTPError as e:
            body=b'';status=e.code;cache=e.headers.get('X-Cache','') if e.headers else ''
        except Exception as e:
            row['error']=type(e).__name__
            time.sleep(.5)
            continue
        if status==200:
            try:
                obj=json.loads(body)
                results=obj.get('MultihashResults') or []
                providers=sum(len(x.get('ProviderResults') or []) for x in results)
                ids=[]
                for x in results:
                    for p in x.get('ProviderResults') or []:
                        provider=(p.get('Provider') or {}).get('ID')
                        if provider:ids.append(provider)
            except ValueError:
                providers=0;ids=[]
            if providers:
                row['first_index_ms']=round((time.monotonic()-t0)*1000,2)
                row['query_ms']=round((time.monotonic()-started)*1000,2)
                row['provider_count']=providers
                row['provider_ids']=ids[:8]
                row['pinata_indexed']=PINATA in ids
                row['cache']=cache
                break
        if status in (401,403,429):
            row['error']='http_'+str(status)
            break
        time.sleep(.55)
    if 'first_index_ms' not in row and 'error' not in row:
        row['timeout_ms']=round((time.monotonic()-t0)*1000,2)
    emit(row)

def pinata_indexer_probe(cid,t0,mint):
    row={'kind':'pinata_indexer_result','mint':mint,'cid':cid,'attempts':0}
    url='https://indexer.pinata.cloud/routing/v1/providers/'+urllib.parse.quote(cid,safe='')
    deadline=t0+15
    while time.monotonic()<deadline:
        row['attempts']+=1
        started=time.monotonic()
        try:
            req=urllib.request.Request(url,headers={'User-Agent':'ipfs-accelerator-lab/1','Accept':'application/json'})
            with urllib.request.urlopen(req,timeout=3) as resp:
                body=resp.read(65536)
                status=resp.status
        except urllib.error.HTTPError as e:
            body=b'';status=e.code
        except Exception as e:
            row['error']=type(e).__name__
            time.sleep(.5)
            continue
        if status==200:
            try:
                obj=json.loads(body)
                providers=obj.get('Providers') or []
                ids=[x.get('ID') for x in providers if x.get('ID')]
                protocols=sorted({z for x in providers for z in (x.get('Protocols') or [])})
            except ValueError:
                ids=[];protocols=[]
            if ids:
                row['first_pinata_index_ms']=round((time.monotonic()-t0)*1000,2)
                row['query_ms']=round((time.monotonic()-started)*1000,2)
                row['provider_count']=len(ids)
                row['provider_ids']=ids[:8]
                row['protocols']=protocols
                row['pinata_indexed']=PINATA in ids
                break
        if status in (401,403,429):
            row['error']='http_'+str(status)
            break
        time.sleep(.4)
    if 'first_pinata_index_ms' not in row and 'error' not in row:
        row['timeout_ms']=round((time.monotonic()-t0)*1000,2)
    emit(row)

def measure(mint,cid,api):
    t0=time.monotonic()
    emit({'kind':'measure_start','t':time.time(),'mint':mint,'cid':cid,'codec':fetchd.decode_cid(cid)[0]})
    for target,args in ((dht_probe,(api,cid,t0,mint)),(indexer_probe,(cid,t0,mint)),(pinata_indexer_probe,(cid,t0,mint))):
        worker=threading.Thread(target=target,args=args,daemon=True)
        with LOCK:WORKERS.append(worker)
        worker.start()

async def listen(seconds,api,max_cids):
    end=time.monotonic()+seconds
    measured=set();seen_cids=set()
    async with websockets.connect('wss://pumpdev.io/ws',open_timeout=8,ping_interval=20,ping_timeout=20,max_size=2<<20) as ws:
        await ws.send(json.dumps({'method':'subscribeNewToken'}))
        emit({'kind':'subscribed','t':time.time()})
        while time.monotonic()<end and len(measured)<max_cids:
            try:raw=await asyncio.wait_for(ws.recv(),timeout=max(1,end-time.monotonic()))
            except asyncio.TimeoutError:break
            try:data=json.loads(raw)
            except ValueError:continue
            event=data.get('data') if isinstance(data.get('data'),dict) else data
            if event.get('txType') not in (None,'create'):
                continue
            cid=parse_cid(event.get('uri') or event.get('metadataUri'))
            mint=event.get('mint') or event.get('token') or ''
            if not cid or not mint or mint in measured:
                continue
            row={'kind':'create','t':time.time(),'mint':mint,'cid':cid,'source':'pumpdev','signature':event.get('signature')}
            mh=multihash_key(cid)
            if mh in seen_cids:
                row['kind']='measure_skip';row['reason']='reused_cid'
                emit(row);continue
            seen_cids.add(mh);measured.add(mint)
            emit(row)
            measure(mint,cid,api)

def main(seconds=300,max_cids=16,outpath='runs/r245/routing-live.jsonl'):
    os.makedirs('runs/r245',exist_ok=True)
    name='r245-dht-'+str(os.getpid());api=None
    signal.signal(signal.SIGTERM,lambda signum,frame:sys.exit(128+signum))
    try:
        api=start_node(name,0)
        with locked_output(outpath) as out:
            global OUT
            OUT=out
            emit({'kind':'start','t':time.time(),'seconds':seconds,'max_cids':max_cids})
            asyncio.run(listen(seconds,api,max_cids))
            deadline=time.monotonic()+20
            while time.monotonic()<deadline:
                with LOCK:workers=list(WORKERS)
                if workers and all(not x.is_alive() for x in workers):break
                time.sleep(.2)
            with LOCK:workers=list(WORKERS)
            unfinished=sum(x.is_alive() for x in workers)
            if unfinished:emit({'kind':'warning','reason':'measurement_threads_unfinished','count':unfinished})
            emit({'kind':'end','t':time.time()})
    finally:
        run_cmd('docker','rm','-f',name)
if __name__=='__main__':
    main(int(sys.argv[1]) if len(sys.argv)>1 else 300,int(sys.argv[2]) if len(sys.argv)>2 else 16,sys.argv[3] if len(sys.argv)>3 else 'runs/r245/routing-live.jsonl')
