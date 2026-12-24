"""Follow only new gateway events. Deliver the two roots independently, with a paired
live test of UnixFS retrieval. This process does not re-subscribe to the feeds."""
import concurrent.futures as cf
import contextlib,hashlib,json,threading,time,sys,os,signal
from pathlib import Path
from batch_file import read as read_batch
from split_report import refresh
import fcntl
from dagrelay import peer,file_car,parse,binary,check
from channels import gateway,passive

BASE=Path(__file__).resolve().parent
lock=threading.Lock()
stop=threading.Event()
PREFIX='pipeline'
def log(name,row):
    with lock,open(PREFIX+'-'+name+'.jsonl','a') as f:print(json.dumps(row),file=f,flush=True)

def ms(start):return round((time.monotonic()-start)*1000)

def reason(e):
    if isinstance(e,ValueError) and str(e) in ('incomplete_batch','DONT_HAVE','hash','not_flat','not_file','push_http','size','passive_miss','timeout'):
        return str(e)
    return type(e).__name__

def job(c,fetch,kind,deadline):
    def one(k):
        if time.monotonic()>=deadline:raise TimeoutError()
        return fetch(k)
    if kind=='meta':
        data,car,n=file_car(c,one,524288)
        obj=json.loads(data)
        check(isinstance(obj,dict),'not_object')
        return data,car,n
    return file_car(c,one)

def first(tasks,keep_pair=False):
    errors=[]
    for f in cf.as_completed(tasks):
        try:val=f.result()
        except Exception as e:
            errors.append([tasks[f],reason(e)])
            continue
        for t,route in tasks.items():
            if not (keep_pair and route.startswith('pinata-')):t.cancel()
        return tasks[f],val,errors
    return None,None,errors

def bench(row,fetch,slot,width,gate,deadline):
    c=row['cid']
    b=dict(tx=row['tx'],cid=c,slot=slot,width=width,at=time.time())
    t=time.monotonic()
    try:
        gate.wait(timeout=4)
        t=time.monotonic()
        b['at']=time.time()
        if t>=deadline:raise TimeoutError()
        (raw,car,n),calls=read_batch(c,fetch,width,deadline)
        b.update(blocks=n,calls=calls,size=len(raw),digest=hashlib.sha256(raw).hexdigest(),status='ok')
        return raw,car,n
    except Exception as e:
        b['status']=reason(e)
        raise
    finally:
        b['ms']=ms(t)
        log('batch',b)

def deliver(push,r,kind,root,parts,start):
    raw,car,n=parts
    push(root,raw,car)
    stamp=ms(start)
    log('ready',dict(tx=r['tx'],chain=r['chain'],token=r['token'],kind=kind,cid=root,
           gateway='memelab-'+kind,path='/ipfs/'+root,t0=r['t0'],ms=stamp,at=time.time(),
           size=len(raw),car=len(car),blocks=n))
    return stamp

def event(row,start,peers,images,flat,meta_pool,img_pool,out,pushes):
    r={k:row[k] for k in ('tx','token','chain','launchpad','meta','t0')}
    r.update(queue_ms=ms(start),status='no_metadata_cid')
    pending=None
    try:
        mc=r['meta']
        if not mc:return
        binary(mc)
        r.update(status='metadata_failed',errors=[])
        for i,offset in enumerate([0,.65,2]):
            if ms(start)>=10000:break
            if i:time.sleep(max(0,start+offset-time.monotonic()))
            tasks={meta_pool.submit(job,mc,f,'meta',start+10):name for name,f in peers.items()}
            src,meta,err=first(tasks)
            r['errors']+=err
            if meta:break
        if not meta:return
        r.update(meta_fetch_ms=ms(start),meta_source=src,meta_round=i+1,meta_bytes=len(meta[0]))
        pending=out.submit(deliver,pushes[0],r,'metadata',mc,meta,start)
        url=json.loads(meta[0]).get('image')
        if not isinstance(url,str):r['status']='missing_image';return
        c,path=parse(url)
        if not c or path:r['status']='unsupported_image';return
        r.update(cid=c,status='image_failed')
        root=binary(c)
        if ms(start)>=10000:return
        tasks={img_pool.submit(job,c,f,'image',start+10):name for name,f in images.items()}
        if root[:2]==b'\x01\x55':
            f=flat[hashlib.sha256(c.encode()).digest()[0]%2]
            tasks[img_pool.submit(job,c,f,'image',start+10)]='pinata'
        else:
            gate=threading.Barrier(2)
            swap=hashlib.sha256(c.encode()).digest()[0]%2
            for slot in (0,1):
                w=(1,8)[slot^swap]
                tasks[img_pool.submit(bench,r,flat[slot],slot,w,gate,start+10)]='pinata-'+str(w)
        src,logo,err=first(tasks,keep_pair=True)
        r['errors']+=err
        if not logo:return
        r.update(image_fetch_ms=ms(start),image_source=src,blocks=logo[2],size=len(logo[0]))
        r['image_ms']=deliver(pushes[1],r,'logo',c,logo,start)
        r['status']='image_only'
    except Exception as e:r['error']=reason(e)
    finally:
        if pending:
            try:r['meta_ms']=pending.result()
            except Exception as e:r['meta_error']=reason(e)
        if 'meta_ms' in r and 'image_ms' in r:
            r['pair_ms']=max(r['meta_ms'],r['image_ms'])
            r['status']='ok' if r['pair_ms']<=10000 else 'late'
        log('results',r)

def run(seconds,limit):
    with contextlib.ExitStack() as stack:
        enter=stack.enter_context
        pushes=[enter(gateway('memelab-'+k)) for k in ('metadata','logo')]
        discovery,n=enter(passive('memelab-split-dht'))
        peers={'dht':discovery,'pinata':enter(peer('pinata')),'dhtpeer':enter(peer('dhtpeer'))}
        images={'dht':discovery,'dhtpeer':enter(peer('dhtpeer'))}
        flat=[enter(peer('pinata','.lab-kubo/batch')) for _ in range(2)]
        pools=[enter(cf.ThreadPoolExecutor(i)) for i in [12,16,3,4]]
        src=enter(open('gateway-events.jsonl'))
        src.seek(0,2)
        log('health',dict(start=time.time(),seconds=seconds,limit=limit,table=n))
        end=time.monotonic()+seconds
        count=0
        tick=last=time.monotonic()
        while not stop.is_set() and time.monotonic()<end and count<limit:
            if time.monotonic()-tick>30:
                refresh(PREFIX)
                tick=time.monotonic()
                if Path('.lab-kubo/pipeline.stop').exists() or tick-last>300:break
            pos=src.tell()
            line=src.readline()
            if not line.endswith('\n'):
                src.seek(pos);stop.wait(.01);continue
            row=json.loads(line)
            last=time.monotonic()
            count+=1
            t=time.monotonic()-max(0,time.time()-row['t0'])
            log('events',dict(tx=row['tx'],meta=row['meta'],t0=row['t0'],launchpad=row['launchpad']))
            pools[-1].submit(event,row,t,peers,images,flat,*pools[:3],pushes)
    log('health',dict(end=time.time()))
    refresh(PREFIX)
if __name__=='__main__':
    os.chdir(BASE)
    for sig in (signal.SIGINT,signal.SIGTERM):signal.signal(sig,lambda *_:stop.set())
    instance=open('.lab-kubo/pipeline.lock','a')
    fcntl.flock(instance,fcntl.LOCK_EX|fcntl.LOCK_NB)
    if Path('.lab-kubo/pipeline.stop').exists():raise SystemExit('stop marker')
    run(int(sys.argv[1]),int(sys.argv[2]))
