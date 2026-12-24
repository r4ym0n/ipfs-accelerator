"""Prospective event race. Only validated IPFS roots are handed to isolated receivers."""
import concurrent.futures as cf
import contextlib,hashlib,http.client,json,os,queue,subprocess,sys,threading,time
from channels import gateway,passive
from dagrelay import binary,check,file_car,parse,peer
from batch_file import read as batch
from split_loop import reason

lock=threading.Lock()
def log(kind,**x):
    with lock: print(json.dumps(dict(kind=kind,at=time.time(),**x)),flush=True)
def flap(c):
    binary(c)
    conn=http.client.HTTPSConnection('flap.mypinata.cloud',timeout=4)
    try:
        conn.request('GET','/ipfs/'+c+'?format=raw',headers={'User-Agent':'relay-lab/1','Accept':'application/vnd.ipld.raw'})
        response=conn.getresponse()
        check(response.status==200,'http')
        b=response.read(4194305)
        check(len(b)<=4194304,'size')
        return b
    finally:conn.close()
def stage(x,role,c,ways,pool):
    def fetch(name,f):
        result=dict(tx=x['tx'],role=role,route=name,cid=c,start=time.time())
        deadline=x['t0']+10
        def one(k):
            if time.time()>=deadline:raise TimeoutError()
            return f(k)
        try:
            if time.time()>=deadline:raise TimeoutError()
            if role=='image' and name=='pinata' and binary(c)[:2]!=b'\x01\x55':
                data,_=batch(c,f,8,time.monotonic()+deadline-time.time())
            else:data=file_car(c,one,524288 if role=='meta' else 4194304)
            raw,car,n=data
            if role=='meta':check(isinstance(json.loads(raw),dict),'json')
            check(raw,'empty')
            result.update(ok=True,size=len(raw),blocks=n,sha=hashlib.sha256(raw).hexdigest())
            return data
        except Exception as e:
            result.update(ok=False,error=reason(e))
            raise
        finally:log('path',**result)
    tasks={pool.submit(fetch,k,v):k for k,v in ways.items()}
    for t in cf.as_completed(tasks):
        if t.exception() is None:return tasks[t],t.result()
    return None,None
def handle(x,paths,pools,pushers,out):
    r={k:x[k] for k in ('t0','tx','token','source','meta','launchpad')}
    def deliver(i,c,data):
        raw,car,n=data
        pushers[i](c,raw,car)
        return time.time()
    pending=None
    try:
        for i,role in enumerate(['meta','image']):
            c=r['meta' if not i else 'cid']
            ways=dict(paths[i])
            # The dedicated HTTP gateway can return a reconstructed UnixFS file
            # even when format=raw was requested. Only use it for raw roots.
            if x['launchpad']=='Flap' and (binary(c)[:2]==b'\x01\x55' or '--probe-dag' in sys.argv):
                ways['flap']=flap
            r['status']=role+'_failed'
            source,data=stage(x,role,c,ways,pools[i])
            if data is None:return
            r[role+'_source']=source
            r[role+'_fetch']=time.time()
            r[role+'_car']=len(data[1])
            if not i:
                pending=out.submit(deliver,i,c,data)
                r['status']='unsupported_image'
                addr=json.loads(data[0]).get('image')
                if not isinstance(addr,str):return
                logo,path=parse(addr)
                if not logo or path:return
                binary(logo);r['cid']=logo
            else:
                r['blocks']=data[2];r['digest']=hashlib.sha256(data[0]).hexdigest()
                r['status']='image_push_failed'
                r['image_ready']=deliver(i,c,data)
    except Exception as e:r['error']=reason(e)
    finally:
        if pending:
            try:r['meta_ready']=pending.result()
            except Exception as e:r['status']='meta_push_failed';r['meta_error']=reason(e)
        if 'meta_ready' in r and 'image_ready' in r:
            r['ready']=max(r['meta_ready'],r['image_ready'])
            r['status']='ok' if r['ready']<=x['t0']+10 else 'late'
        log('result',**r)
def run(duration):
    with contextlib.ExitStack() as stack:
        enter=stack.enter_context
        pushers=[enter(gateway('memelab-next-'+k)) for k in ['meta','image']]
        dht,n=enter(passive('memelab-next-dht'))
        paths=[dict(dht=dht,**{k:enter(peer(k,'.lab-kubo/platform')) for k in ['pinata','filebase','dhtpeer']}) for _ in range(2)]
        meta,images,out,workers=[enter(cf.ThreadPoolExecutor(n)) for n in (12,16,3,6)]
        status=collect(stack,duration,n,lambda x:workers.submit(handle,x,paths,(meta,images),pushers,out))
    log('end')
    if status:raise RuntimeError('PumpDev subscription failed')
def collect(stack,duration,n,submit):
    enter=stack.enter_context
    src=enter(open('gateway-events.jsonl'))
    src.seek(0,2)
    start=time.time();end=start+duration
    dev=enter(subprocess.Popen([sys.executable,'platform_ws.py',str(duration),'--events'],stdout=subprocess.PIPE))
    q=queue.Queue()
    def read():
        for line in dev.stdout:q.put(json.loads(line))
    th=threading.Thread(target=read,daemon=True);th.start()
    log('start',start=start,end=end,table=n)
    seen={};tasks=[]
    while time.time()<end or th.is_alive() or not q.empty():
        pos=src.tell();line=src.readline()
        if line.endswith('\n'):
            v=json.loads(line)
            if v['launchpad'] in ['Pump.fun','Flap'] and v.get('meta'):
                q.put(dict(v,source='PumpPortal' if v['chain']=='SOL' else 'Flap'))
        else:src.seek(pos)
        if q.empty():time.sleep(.005);continue
        x=q.get()
        if not start<=x['t0']<=end:continue
        key=(x['chain'],x['token'])
        prev=seen.get(key)
        log('event',source=x['source'],t0=x['t0'],token=x['token'],tx=x['tx'],meta=x['meta'],duplicate=bool(prev),conflict=bool(prev and prev['meta']!=x['meta']))
        if prev:continue
        seen[key]=x
        tasks.append(submit(x))
    th.join()
    status=dev.wait(timeout=5)
    for t in tasks:t.result()
    log('drained',count=len(tasks),feed=status)
    return status
if __name__=='__main__':run(int(sys.argv[1]))
