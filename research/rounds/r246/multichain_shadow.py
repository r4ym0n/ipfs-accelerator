"""R246 multi-chain IPNI entries shadow-prefill experiment.

Observes Pinata advertisement chains surfaced by cid.contact, samples bounded
candidate blocks, validates metadata locally, and measures whether validated
content/images are ready before PumpDev create events.
"""
import asyncio,base64,concurrent.futures,fcntl,json,os,queue,random,re,signal,subprocess,sys,threading,time,urllib.request
import requests,websockets

ROOT=os.path.abspath(os.path.join(os.path.dirname(__file__),'../../..'))
for path in (ROOT+'/services/fetchd/src',ROOT+'/services/field',ROOT+'/research/rounds/r129'):
    sys.path.insert(0,path)
import fetchd,probe

IMAGE='ipfs/kubo:v0.39.0'
PROVIDER='Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4'
STATUS='https://cid.contact/sync/status/'+PROVIDER
HOST='https://production-epr-ipfs-ads.s3.us-east-1.amazonaws.com/'
GATEWAY='https://gateway-v3.pinata.cloud'
MAX_PAGES=8
MAX_IMAGE_BYTES=2<<20
EMIT_LOCK=threading.Lock()
OUT=None

def locked_output(path):
    out=open(path,'a+')
    try:fcntl.flock(out.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:
        out.close();raise SystemExit('output in use: '+path)
    out.seek(0);out.truncate()
    return out

def emit(row):
    with EMIT_LOCK:
        OUT.write(json.dumps(row,sort_keys=True,separators=(',',':'))+'\n');OUT.flush()

def run_cmd(*args):
    return subprocess.run(args,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)

def wait_api(api,secs=10):
    end=time.time()+secs
    while time.time()<end:
        try:
            urllib.request.urlopen(urllib.request.Request(api+'/api/v0/id',data=b''),timeout=.5).read()
            return True
        except Exception:time.sleep(.1)
    return False

def start_node(name):
    run_cmd('docker','rm','-f',name)
    subprocess.run(['docker','run','-d','--rm','--name',name,'-p','127.0.0.1::5001',IMAGE],check=True,stdout=subprocess.DEVNULL)
    template='{{(index (index .NetworkSettings.Ports "5001/tcp") 0).HostPort}}'
    port=int(subprocess.check_output(['docker','inspect','-f',template,name],text=True).strip())
    api=f'http://127.0.0.1:{port}'
    if not wait_api(api):raise RuntimeError(name+' not ready')
    return api

def parse_cid(ref):
    cid,tail=fetchd.split_ipfs_ref(ref or '')
    if tail or not fetchd.supported_root(cid):return ''
    return cid

def multihash_key(cid):
    parsed=fetchd.decode_cid(cid)
    return (bytes([parsed[1],len(parsed[2])])+parsed[2]).hex() if parsed else ''

def decode_context(ad):
    raw=(ad.get('ContextID') or {}).get('/',{}).get('bytes','')
    if not raw:return ''
    try:return base64.b64decode(raw+'===').decode('utf-8','replace')
    except Exception:return ''

def get_json(session,key):
    if not re.fullmatch('baguqeera[a-z2-7]{52}',key):raise ValueError('link')
    r=session.get(HOST+key,timeout=5)
    r.raise_for_status()
    data=r.content
    if len(data)>1048576 or not fetchd.verify_block(fetchd.decode_cid(key),data):raise ValueError('object')
    return json.loads(data),r.headers.get('Last-Modified','')

def collect(obj):
    found=[]
    processing=obj.get('Processing') or {}
    if processing.get('CurrentAd'):
        found.append((processing['CurrentAd'],'processing'))
    for section in ('ScanHistory','ProcessingHistory'):
        for hist in obj.get(section) or []:
            for field in ('HeadAd','CurrentAd'):
                if hist.get(field):found.append((hist[field],section+'.'+field))
    return found

class State:
    def __init__(self,sample_rate,max_probes):
        self.lock=threading.Lock()
        self.rand=random.Random(246)
        self.sample_rate=sample_rate;self.max_probes=max_probes
        self.max_backfill=0
        self.entries={}
        self.probes={}
        self.images={}
        self.selected=set()
        self.image_jobs=set()
        self.mints=set()
        self.counts={}
        self.ads=set()
        self.backfilled=set()

    def inc(self,key,n=1):
        with self.lock:self.counts[key]=self.counts.get(key,0)+n

    def consider(self,mh,info,probeq):
        with self.lock:
            self.counts['entry_hashes']=self.counts.get('entry_hashes',0)+1
            if mh in self.entries:
                self.counts['entry_duplicates']=self.counts.get('entry_duplicates',0)+1
                return
            self.entries[mh]=info
            eligible=len(mh)==68 and mh.startswith('1220')
            if not eligible:
                self.counts['ineligible_mh']=self.counts.get('ineligible_mh',0)+1
                return
            self.counts['eligible_mh']=self.counts.get('eligible_mh',0)+1
            if len(self.selected)>=self.max_probes or self.rand.random()>=self.sample_rate:
                return
            self.selected.add(mh)
        try:probeq.put_nowait(info)
        except queue.Full:self.inc('probe_queue_drop')

    def snapshot(self,mh):
        with self.lock:
            return self.entries.get(mh),self.probes.get(mh),self.images.get(mh)

def scan_ad(key,seen_at,source,state,probeq,depth=0,max_backfill=0,stop=None):
    with state.lock:
        first=key not in state.ads
        if not first and key in state.backfilled:return
        state.ads.add(key)
        if depth<max_backfill:state.backfilled.add(key)
    session=requests.Session();session.headers.update({'User-Agent':'ipfs-accelerator-lab/1'})
    try:
        ad,lastmod=get_json(session,key)
        entry_key=(ad.get('Entries') or {}).get('/','')
        if first:
            emit({'kind':'scan_ad','t':seen_at,'ad':key,'source':source,'provider':ad.get('Provider'),
                  'context':decode_context(ad),'last_modified':lastmod,'entries':entry_key,
                  'prev':bool(ad.get('PreviousID')),'remove':bool(ad.get('IsRm')),'depth':depth})
            for page_no in range(MAX_PAGES):
                if not entry_key or (stop and stop.is_set()):break
                page,plm=get_json(session,entry_key)
                hashes=[base64.b64decode(x['/']['bytes']+'===').hex() for x in page.get('Entries') or []]
                seen_page_t=time.time()
                emit({'kind':'scan_page','t':seen_page_t,'ad':key,'entries':entry_key,'page':page_no,
                      'n':len(hashes),'mh':hashes,'last_modified':plm})
                for mh in hashes:
                    state.consider(mh,{'mh':mh,'t':seen_page_t,'ad':key,'entries':entry_key,'page':page_no,'last_modified':plm},probeq)
                nxt=(page.get('Next') or {}).get('/')
                if page_no==MAX_PAGES-1 and nxt:
                    emit({'kind':'scan_truncated','t':time.time(),'ad':key,'entries':entry_key,'page':page_no})
                entry_key=nxt
        prev=(ad.get('PreviousID') or {}).get('/','')
        if prev and depth<max_backfill and not (stop and stop.is_set()):
            scan_ad(prev,time.time(),source+'/prev',state,probeq,depth+1,max_backfill,stop)
    except Exception as e:
        emit({'kind':'scan_ad_error','t':seen_at,'ad':key,'error':type(e).__name__,'detail':str(e)[:100]})

def scan_loop(seconds,state,probeq,stop):
    session=requests.Session();session.headers.update({'User-Agent':'ipfs-accelerator-lab/1'})
    seen=set();end=time.monotonic()+seconds
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        while time.monotonic()<end and not stop.is_set():
            try:
                r=session.get(STATUS,timeout=4)
                if r.status_code!=200:
                    emit({'kind':'status_error','t':time.time(),'error':'http_'+str(r.status_code),'detail':r.text[:100]})
                    stop.wait(10 if r.status_code==429 else 1);continue
                obj=r.json()
                for key,source in collect(obj):
                    if key in seen:continue
                    seen.add(key);pool.submit(scan_ad,key,time.time(),source,state,probeq,0,state.max_backfill,stop)
            except Exception as e:
                emit({'kind':'status_error','t':time.time(),'error':type(e).__name__,'detail':str(e)[:100]})
            stop.wait(1)
    emit({'kind':'scan_end','t':time.time(),'ads':len(state.ads)})

def metadata_cid(kind,mh):
    raw=bytes.fromhex(mh)
    codec=85 if kind=='raw_token_ipfs' else 112
    return 'b'+base64.b32encode(bytes([1,codec])+raw).decode().lower().rstrip('=')

def write_metadata_block(api,cid,block):
    parsed=fetchd.decode_cid(cid)
    codec={85:'raw',112:'dag-pb'}.get(parsed[0]) if parsed else None
    if not codec or len(block)>4096 or not fetchd.verify_block(parsed,block):return 'mismatch'
    body,headers=fetchd.multipart_file(block,'block')
    try:
        receipt=fetchd.ipfs_api(api,'block/put?cid-codec='+codec+'&mhtype=sha2-256&pin=false',data=body,headers=headers,timeout=2)
        return 'written' if fetchd.same_cid(json.loads(receipt).get('Key',''),cid) else 'wrong_receipt'
    except Exception:return 'failed'

def probe_one(item,api,state,imageq):
    mh=item['mh'];started=time.time();mono=time.monotonic()
    row={'kind':'probe_result','t':started,'mh':mh,'ad':item['ad'],'page':item['page'],
         'entry_t':item['t'],'entry_last_modified':item.get('last_modified','')}
    try:cid=probe.rawcid(mh)
    except ValueError:
        row['error']='multihash';row['done_t']=time.time();emit(row);return
    row['cid']=cid
    try:
        r=requests.get(GATEWAY+'/ipfs/'+cid+'?format=raw',stream=True,timeout=(2,3),
                       headers={'Accept':'application/vnd.ipld.raw','Range':'bytes=0-4095','User-Agent':'ipfs-accelerator-lab/1'})
        row['status']=r.status_code
        data=b''
        if r.status_code in (200,206):
            r.raw.decode_content=True;data=r.raw.read(4096)
        r.close()
    except Exception as e:
        row['error']=type(e).__name__;data=b''
    validated_t=None
    if data:
        row['read']=len(data)
        row['verified']=bool(fetchd.verify_block(fetchd.decode_cid(cid),data))
        if row['verified']:
            validated_t=time.time();row['validated_t']=validated_t
            kind,image=probe.classify(data)
            row['content_kind']=kind
            if image:row['image']=image
            if kind in ('raw_token_ipfs','pb_token_ipfs'):
                meta=metadata_cid(kind,mh);row['metadata_cid']=meta
                row['metadata_write']=write_metadata_block(api,meta,data)
                row['metadata_write_done_t']=time.time()
                if image:
                    with state.lock:
                        image_mh=multihash_key(image)
                        duplicate=image_mh in state.image_jobs
                        if not duplicate:state.image_jobs.add(image_mh)
                    if not duplicate:
                        try:
                            imageq.put_nowait({'meta_mh':mh,'metadata_cid':meta,'image':image,'probe_t':validated_t})
                            row['image_queued']=True
                        except queue.Full:row['image_queued']='full'
                    else:row['image_queued']='duplicate'
    row['ms']=round((time.monotonic()-mono)*1000,2)
    row['done_t']=time.time()
    with state.lock:state.probes[mh]=row.copy()
    emit(row)

def probe_workers(n,probeq,api,state,imageq):
    def run():
        while True:
            item=probeq.get()
            if item is None:return
            probe_one(item,api,state,imageq)
            time.sleep(.45)
    workers=[threading.Thread(target=run,daemon=True) for _ in range(n)]
    for w in workers:w.start()
    return workers

def image_one(job,api):
    cid=job['image'];started=time.time();mono=time.monotonic()
    row={'kind':'image_result','t':started,'meta_mh':job['meta_mh'],'metadata_cid':job['metadata_cid'],
         'image':cid,'probe_t':job['probe_t']}
    data=b'';complete=False;error=''
    try:
        r=requests.post(api+'/api/v0/cat',params={'arg':cid},stream=True,timeout=(2,5))
        row['status']=r.status_code
        if r.status_code==200:
            chunks=[];total=0;deadline=time.monotonic()+10
            for chunk in r.iter_content(65536):
                if not chunk:continue
                chunks.append(chunk);total+=len(chunk)
                if total>MAX_IMAGE_BYTES:
                    error='too_large';break
                if time.monotonic()>deadline:
                    error='deadline';break
            data=b'' if error else b''.join(chunks)
            complete=not error
            row['bytes']=total
        else:error='http_'+str(r.status_code)
        r.close()
    except Exception as e:error=type(e).__name__
    if complete and data:
        try:
            from PIL import Image
            import io
            im=Image.open(io.BytesIO(data));im.load()
            row.update({'complete':True,'format':im.format,'width':im.width,'height':im.height})
        except Exception as e:
            row['complete']=False;error='decode_'+type(e).__name__
    else:row['complete']=False
    if error:row['error']=error
    row['ms']=round((time.monotonic()-mono)*1000,2)
    row['done_t']=time.time()
    return row

def image_worker(imageq,api,state):
    while True:
        job=imageq.get()
        if job is None:return
        row=image_one(job,api)
        with state.lock:state.images[job['meta_mh']]=row.copy()
        emit(row)

def pre_state(state,mh,now):
    entry,prow,irow=state.snapshot(mh)
    row={}
    if entry and entry['t']<now:
        row['entry_before']=True;row['entry_lead_ms']=round((now-entry['t'])*1000,2)
    if prow and prow.get('content_kind') in ('raw_token_ipfs','pb_token_ipfs'):
        write_done=prow.get('metadata_write_done_t') or prow.get('done_t',0)
        if prow.get('metadata_write')=='written' and write_done<now:
            row['metadata_ready_before']=True;row['metadata_lead_ms']=round((now-write_done)*1000,2)
    if irow and irow.get('complete') and irow.get('done_t',0)<now:
        row['image_ready_before']=True;row['image_lead_ms']=round((now-irow['done_t'])*1000,2)
    return row

async def listen(seconds,state):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        try:
            async with websockets.connect('wss://pumpdev.io/ws',open_timeout=8,ping_interval=20,ping_timeout=20,max_size=2<<20) as ws:
                await ws.send(json.dumps({'method':'subscribeNewToken'}))
                emit({'kind':'subscribed','t':time.time()})
                while time.monotonic()<end:
                    try:raw=await asyncio.wait_for(ws.recv(),timeout=max(1,end-time.monotonic()))
                    except asyncio.TimeoutError:break
                    try:data=json.loads(raw)
                    except ValueError:continue
                    event=data.get('data') if isinstance(data.get('data'),dict) else data
                    if event.get('txType') not in (None,'create'):continue
                    cid=parse_cid(event.get('uri') or event.get('metadataUri') or event.get('metadata_uri'))
                    mint=event.get('mint') or event.get('token') or ''
                    if not cid or not mint:continue
                    now=time.time();mh=multihash_key(cid)
                    with state.lock:
                        duplicate=mint in state.mints
                        if not duplicate:state.mints.add(mint)
                    if duplicate:continue
                    row={'kind':'create','t':now,'mint':mint,'cid':cid,'source':'pumpdev','signature':event.get('signature'),'mh':mh}
                    row.update(pre_state(state,mh,now))
                    emit(row)
        except Exception as e:
            emit({'kind':'source_error','t':time.time(),'error':type(e).__name__,'detail':str(e)[:100]})
            await asyncio.sleep(1)

def main(seconds=360,max_probes=240,outpath='runs/r246/multichain-shadow.jsonl',sample_rate=.01,backfill=24):
    os.makedirs(os.path.dirname(outpath),exist_ok=True)
    name='r246-shadow-'+str(os.getpid());api=None
    signal.signal(signal.SIGTERM,lambda signum,frame:sys.exit(128+signum))
    stop=threading.Event()
    try:
        api=start_node(name)
        with locked_output(outpath) as out:
            global OUT
            OUT=out
            state=State(sample_rate,max_probes);state.max_backfill=backfill;probeq=queue.Queue(maxsize=128);imageq=queue.Queue(maxsize=32)
            emit({'kind':'start','t':time.time(),'seconds':seconds,'max_probes':max_probes,'sample_rate':sample_rate,
                  'max_pages':MAX_PAGES,'max_image_bytes':MAX_IMAGE_BYTES,'backfill':backfill})
            scan=threading.Thread(target=scan_loop,args=(seconds,state,probeq,stop),daemon=True)
            scan.start()
            workers=probe_workers(3,probeq,api,state,imageq)
            imagers=[threading.Thread(target=image_worker,args=(imageq,api,state),daemon=True) for _ in range(2)]
            for w in imagers:w.start()
            try:asyncio.run(listen(seconds,state))
            finally:
                stop.set();scan.join(timeout=20)
                for _ in workers:probeq.put(None)
                for w in workers:w.join(timeout=8)
                for _ in imagers:imageq.put(None)
                for w in imagers:w.join(timeout=8)
                unfinished={'scan':scan.is_alive(),'probe_workers':sum(w.is_alive() for w in workers),'image_workers':sum(w.is_alive() for w in imagers)}
                if any(unfinished.values()):emit({'kind':'warning','reason':'shutdown_workers_unfinished',**unfinished})
            with state.lock:counts=dict(state.counts)
            counts.update({'unique_entries':len(state.entries),'selected':len(state.selected),'probed':len(state.probes),
                           'images_finished':len(state.images),'events':len(state.mints)})
            emit({'kind':'summary','t':time.time(),**counts})
            emit({'kind':'end','t':time.time()})
    finally:
        run_cmd('docker','rm','-f',name)

if __name__=='__main__':
    main(int(sys.argv[1]) if len(sys.argv)>1 else 360,
         int(sys.argv[2]) if len(sys.argv)>2 else 240,
         sys.argv[3] if len(sys.argv)>3 else 'runs/r246/multichain-shadow.jsonl',
         float(sys.argv[4]) if len(sys.argv)>4 else .01,
         int(sys.argv[5]) if len(sys.argv)>5 else 24)
