"""R247 full-candidate entries shadow and copycat-cache experiment.

Every sha2-256 entry is probed once under a global request-rate budget. PumpDev
create events also trigger an exact-CID baseline fetch on a separate isolated
Kubo, so analysis can compare shadow prefill, event-triggered retrieval, and
copycat/in-flight cache readiness.
"""
import asyncio,email.utils,json,os,queue,signal,sys,threading,time
import requests,websockets

ROOT=os.path.abspath(os.path.join(os.path.dirname(__file__),'../..'))
for path in (ROOT+'/fetchd/src',ROOT+'/deploy/field',ROOT+'/deploy/r129',ROOT+'/deploy/r246'):
    sys.path.insert(0,path)
import fetchd,probe,multichain_shadow as base

GATEWAY=base.GATEWAY
base_emit=base.emit

def emit(row):
    out=base.OUT
    if out is None or out.closed:return
    try:base_emit(row)
    except (OSError,ValueError):pass
base.emit=emit

def content_key(cid):
    parsed=fetchd.decode_cid(cid or '')
    if not parsed:return ''
    mh=(bytes([parsed[1],len(parsed[2])])+parsed[2]).hex()
    return str(parsed[0])+':'+mh

class RateLimiter:
    def __init__(self,rate):
        self.rate=float(rate);self.capacity=max(1.0,self.rate);self.tokens=self.capacity
        self.updated=time.monotonic();self.lock=threading.Lock()
    def acquire(self):
        while True:
            with self.lock:
                now=time.monotonic()
                self.tokens=min(self.capacity,self.tokens+(now-self.updated)*self.rate)
                self.updated=now
                if self.tokens>=1:
                    self.tokens-=1
                    return
                wait=(1-self.tokens)/self.rate
            time.sleep(min(wait,.25))
    def backoff(self,seconds):
        with self.lock:self.tokens=min(self.tokens,0)-self.rate*seconds

class State:
    def __init__(self):
        self.lock=threading.Lock()
        self.max_backfill=0
        self.entries={};self.probes={};self.images={}
        self.image_jobs=set();self.mints=set();self.counts={}
        self.ads=set();self.backfilled=set()
        self.event_counts={};self.baseline_jobs=set()
        self.baseline_meta={};self.baseline_images={};self.baseline_image_jobs=set()
        self.max_probe_queue=0;self.max_image_queue=0;self.max_event_queue=0
        self.probe_seq=0

    def probe_priority(self,info):
        try:published=email.utils.parsedate_to_datetime(info.get('last_modified','')).timestamp()
        except Exception:published=0
        return -(published or info.get('t',0))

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
        try:
            with self.lock:
                self.probe_seq+=1;seq=self.probe_seq
            probeq.put_nowait((self.probe_priority(info),seq,info))
            with self.lock:
                self.counts['probe_enqueued']=self.counts.get('probe_enqueued',0)+1
                self.max_probe_queue=max(self.max_probe_queue,probeq.qsize())
        except queue.Full:
            with self.lock:self.counts['probe_queue_drop']=self.counts.get('probe_queue_drop',0)+1

    def snapshot(self,mh):
        with self.lock:
            return self.entries.get(mh),self.probes.get(mh),self.images.get(mh)

def write_block(api,cid,block):
    parsed=fetchd.decode_cid(cid)
    codec={85:'raw',112:'dag-pb'}.get(parsed[0]) if parsed else None
    if not codec or len(block)>65536 or not fetchd.verify_block(parsed,block):return 'mismatch'
    body,headers=fetchd.multipart_file(block,'block')
    try:
        receipt=fetchd.ipfs_api(api,'block/put?cid-codec='+codec+'&mhtype=sha2-256&pin=false',data=body,headers=headers,timeout=2)
        return 'written' if fetchd.same_cid(json.loads(receipt).get('Key',''),cid) else 'wrong_receipt'
    except Exception:return 'failed'

def probe_one(item,api,state,imageq,limiter,session):
    mh=item['mh'];started=time.time()
    row={'kind':'probe_result','t':started,'mh':mh,'ad':item['ad'],'page':item['page'],
         'entry_t':item['t'],'entry_last_modified':item.get('last_modified',''),
         'scan_to_probe_ms':round((started-item['t'])*1000,2)}
    try:cid=probe.rawcid(mh)
    except ValueError:
        row['error']='multihash';row['done_t']=time.time();emit(row);return
    row['cid']=cid
    rate_start=time.monotonic();limiter.acquire()
    row['rate_wait_ms']=round((time.monotonic()-rate_start)*1000,2)
    mono=time.monotonic()
    try:
        r=session.get(GATEWAY+'/ipfs/'+cid+'?format=raw',stream=True,timeout=(2,4),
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
                meta=base.metadata_cid(kind,mh);row['metadata_cid']=meta
                row['metadata_write']=write_block(api,meta,data)
                row['metadata_write_done_t']=time.time()
                if image:
                    key=content_key(image)
                    with state.lock:
                        duplicate=key in state.image_jobs
                        if not duplicate:state.image_jobs.add(key)
                    if not duplicate:
                        try:
                            imageq.put_nowait({'meta_mh':mh,'metadata_cid':meta,'image':image,'probe_t':validated_t})
                            row['image_queued']=True
                            with state.lock:state.max_image_queue=max(state.max_image_queue,imageq.qsize())
                        except queue.Full:
                            row['image_queued']='full'
                            with state.lock:state.counts['image_queue_drop']=state.counts.get('image_queue_drop',0)+1
                    else:row['image_queued']='duplicate'
    if row.get('status')==429:limiter.backoff(10)
    row['ms']=round((time.monotonic()-mono)*1000,2)
    row['done_t']=time.time()
    with state.lock:state.probes[mh]=row.copy()
    emit(row)

def probe_workers(n,probeq,api,state,imageq,rate):
    limiter=RateLimiter(rate)
    def run():
        session=requests.Session();session.headers.update({'User-Agent':'ipfs-accelerator-lab/1'})
        while True:
            item=probeq.get()
            if item[2] is None:return
            probe_one(item[2],api,state,imageq,limiter,session)
    workers=[threading.Thread(target=run,daemon=True) for _ in range(n)]
    for w in workers:w.start()
    return workers

def image_worker(imageq,api,state,baseline=False):
    while True:
        job=imageq.get()
        if job is None:return
        row=base.image_one(job,api)
        row['kind']='baseline_image_result' if baseline else 'image_result'
        row['arm']='baseline' if baseline else 'shadow'
        with state.lock:
            if baseline:state.baseline_images[job['meta_mh']]=row.copy()
            else:state.images[job['meta_mh']]=row.copy()
        emit(row)

def fetch_exact_block(session,cid,max_bytes=65536):
    out={}
    try:
        r=session.get(GATEWAY+'/ipfs/'+cid+'?format=raw',stream=True,timeout=(2,5),
                      headers={'Accept':'application/vnd.ipld.raw','Range':'bytes=0-'+str(max_bytes-1),'User-Agent':'ipfs-accelerator-lab/1'})
        out['status']=r.status_code
        data=b''
        if r.status_code in (200,206):
            r.raw.decode_content=True;data=r.raw.read(max_bytes+1)
        r.close()
    except Exception as e:
        return {'error':type(e).__name__}
    if len(data)>max_bytes:
        out['error']='too_large';return out
    out['data']=data
    out['verified']=bool(data) and fetchd.verify_block(fetchd.decode_cid(cid),data)
    return out

def baseline_one(job,api,state,imageq,session):
    cid=job['cid'];mh=job['mh'];started=time.time();mono=time.monotonic()
    row={'kind':'baseline_metadata_result','t':started,'event_t':job['event_t'],'mint':job['mint'],'cid':cid,'mh':mh,
         'queue_ms':round((started-job['event_t'])*1000,2)}
    fetch_cid=cid
    try:
        raw_cid=probe.rawcid(mh)
        if raw_cid!=cid:row['fetch_cid']=raw_cid
        fetch_cid=raw_cid
    except ValueError:pass
    got={};transient={401,403,404,429,500,502,503,504}
    for attempt in range(3):
        got=fetch_exact_block(session,fetch_cid)
        if got.get('verified') or (got.get('status') not in transient and not got.get('error')):break
        if attempt<2:time.sleep(.5*(attempt+1))
    row['attempts']=attempt+1
    for key in ('status','error'):
        if key in got:row[key]=got[key]
    data=got.get('data',b'')
    if data:row['read']=len(data)
    row['verified']=bool(got.get('verified'))
    if row['verified']:
        row['validated_t']=time.time()
        kind,image=probe.classify(data)
        row['content_kind']=kind
        if image:row['image']=image
        if kind in ('raw_token_ipfs','pb_token_ipfs'):
            row['metadata_write']=write_block(api,cid,data)
            row['metadata_write_done_t']=time.time()
            if image:
                key=content_key(image)
                with state.lock:
                    duplicate=key in state.baseline_image_jobs
                    if not duplicate:state.baseline_image_jobs.add(key)
                if not duplicate:
                    try:
                        imageq.put_nowait({'meta_mh':mh,'metadata_cid':cid,'image':image,'probe_t':job['event_t']})
                        row['image_queued']=True
                    except queue.Full:
                        row['image_queued']='full'
                        with state.lock:state.counts['baseline_image_queue_drop']=state.counts.get('baseline_image_queue_drop',0)+1
                else:row['image_queued']='duplicate'
    row['ms']=round((time.monotonic()-mono)*1000,2)
    row['done_t']=time.time()
    with state.lock:state.baseline_meta[mh]=row.copy()
    emit(row)

def baseline_workers(n,eventq,api,state,imageq):
    def run():
        session=requests.Session();session.headers.update({'User-Agent':'ipfs-accelerator-lab/1'})
        while True:
            job=eventq.get()
            if job is None:return
            baseline_one(job,api,state,imageq,session)
    workers=[threading.Thread(target=run,daemon=True) for _ in range(n)]
    for w in workers:w.start()
    return workers

def pre_state(state,mh,now):
    entry,prow,irow=state.snapshot(mh)
    row={}
    if entry and entry['t']<now:
        row['entry_before']=True;row['entry_lead_ms']=round((now-entry['t'])*1000,2)
    if prow and prow.get('content_kind') in ('raw_token_ipfs','pb_token_ipfs'):
        write_done=prow.get('metadata_write_done_t') or prow.get('done_t',0)
        if prow.get('metadata_write')=='written' and write_done<now:
            row['shadow_metadata_ready_before']=True;row['shadow_metadata_lead_ms']=round((now-write_done)*1000,2)
    if irow and irow.get('complete') and irow.get('done_t',0)<now:
        row['shadow_image_ready_before']=True;row['shadow_image_lead_ms']=round((now-irow['done_t'])*1000,2)
    return row

async def listen(seconds,state,eventq):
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
                    cid=base.parse_cid(event.get('uri') or event.get('metadataUri') or event.get('metadata_uri'))
                    mint=event.get('mint') or event.get('token') or ''
                    if not cid or not mint:continue
                    now=time.time();mh=base.multihash_key(cid)
                    with state.lock:
                        duplicate=mint in state.mints
                        if not duplicate:state.mints.add(mint)
                        count=state.event_counts.get(mh,0)+1
                        state.event_counts[mh]=count
                        first=mh not in state.baseline_jobs
                        if first:state.baseline_jobs.add(mh)
                    if duplicate:continue
                    row={'kind':'create','t':now,'mint':mint,'cid':cid,'source':'pumpdev','signature':event.get('signature'),'mh':mh,
                         'repeat':count>1,'repeat_index':count,'baseline_queued':first}
                    row.update(pre_state(state,mh,now))
                    emit(row)
                    if first:
                        try:
                            eventq.put_nowait({'mint':mint,'cid':cid,'mh':mh,'event_t':now})
                            with state.lock:state.max_event_queue=max(state.max_event_queue,eventq.qsize())
                        except queue.Full:
                            with state.lock:state.counts['event_queue_drop']=state.counts.get('event_queue_drop',0)+1
        except Exception as e:
            emit({'kind':'source_error','t':time.time(),'error':type(e).__name__,'detail':str(e)[:100]})
            await asyncio.sleep(1)

def join_queue_workers(q,workers,timeout,priority=False):
    for i in range(len(workers)):q.put((float('inf'),time.time_ns()+i,None) if priority else None)
    deadline=time.monotonic()+timeout
    for w in workers:w.join(max(0,deadline-time.monotonic()))
    return sum(w.is_alive() for w in workers)

def main(seconds=600,outpath='runs/r247/full-shadow.jsonl',backfill=24,workers_n=8,rate=12.0,drain=60):
    os.makedirs(os.path.dirname(outpath) or '.',exist_ok=True)
    suffix=str(os.getpid());shadow_name='r247-shadow-'+suffix;event_name='r247-event-'+suffix
    shadow_api=event_api=None
    signal.signal(signal.SIGTERM,lambda signum,frame:sys.exit(128+signum))
    stop=threading.Event()
    try:
        shadow_api=base.start_node(shadow_name)
        event_api=base.start_node(event_name)
        with base.locked_output(outpath) as out:
            base.OUT=out
            state=State();state.max_backfill=backfill
            probeq=queue.PriorityQueue(maxsize=32768);imageq=queue.Queue(maxsize=1024)
            eventq=queue.Queue(maxsize=1024);baseline_imageq=queue.Queue(maxsize=1024)
            emit({'kind':'start','t':time.time(),'seconds':seconds,'backfill':backfill,'probe_workers':workers_n,
                  'probe_rate':rate,'drain':drain,'max_pages':base.MAX_PAGES,'max_image_bytes':base.MAX_IMAGE_BYTES})
            scan=threading.Thread(target=base.scan_loop,args=(seconds,state,probeq,stop),daemon=True)
            scan.start()
            probes=probe_workers(workers_n,probeq,shadow_api,state,imageq,rate)
            imagers=[threading.Thread(target=image_worker,args=(imageq,shadow_api,state,False),daemon=True) for _ in range(2)]
            baselines=baseline_workers(2,eventq,event_api,state,baseline_imageq)
            baseline_imagers=[threading.Thread(target=image_worker,args=(baseline_imageq,event_api,state,True),daemon=True) for _ in range(2)]
            for w in imagers+baseline_imagers:w.start()
            try:asyncio.run(listen(seconds,state,eventq))
            finally:
                stop.set();scan.join(timeout=20)
                scan_alive=scan.is_alive()
                probe_alive=join_queue_workers(probeq,probes,drain,True)
                baseline_alive=join_queue_workers(eventq,baselines,max(10,drain//3))
                image_alive=join_queue_workers(imageq,imagers,max(10,drain//2))
                baseline_image_alive=join_queue_workers(baseline_imageq,baseline_imagers,max(10,drain//2))
                unfinished={'scan':scan_alive,'probe_workers':probe_alive,'baseline_workers':baseline_alive,
                            'image_workers':image_alive,'baseline_image_workers':baseline_image_alive,
                            'probe_queue':probeq.qsize(),'image_queue':imageq.qsize(),'event_queue':eventq.qsize(),'baseline_image_queue':baseline_imageq.qsize()}
                if scan_alive or probe_alive or baseline_alive or image_alive or baseline_image_alive:
                    emit({'kind':'warning','reason':'shutdown_workers_unfinished',**unfinished})
                emit({'kind':'shutdown','t':time.time(),**unfinished})
            with state.lock:counts=dict(state.counts)
            counts.update({'unique_entries':len(state.entries),'probed':len(state.probes),'images_finished':len(state.images),
                           'events':len(state.mints),'unique_event_metadata':len(state.event_counts),'baseline_metadata':len(state.baseline_meta),
                           'baseline_images_finished':len(state.baseline_images),'max_probe_queue':state.max_probe_queue,
                           'max_image_queue':state.max_image_queue,'max_event_queue':state.max_event_queue})
            emit({'kind':'summary','t':time.time(),**counts})
            emit({'kind':'end','t':time.time()})
    finally:
        base.run_cmd('docker','rm','-f',shadow_name)
        base.run_cmd('docker','rm','-f',event_name)

if __name__=='__main__':
    main(int(sys.argv[1]) if len(sys.argv)>1 else 600,
         sys.argv[2] if len(sys.argv)>2 else 'runs/r247/full-shadow.jsonl',
         int(sys.argv[3]) if len(sys.argv)>3 else 24,
         int(sys.argv[4]) if len(sys.argv)>4 else 8,
         float(sys.argv[5]) if len(sys.argv)>5 else 12.0,
         int(sys.argv[6]) if len(sys.argv)>6 else 60)
