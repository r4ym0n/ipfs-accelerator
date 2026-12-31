"""Observe the one fixed public Pinata publisher. Do not fetch advertised user files."""
import time,json,base64,re,sys,http.client,threading,concurrent.futures as cf,os
import service
host='production-epr-ipfs-ads.s3.us-east-1.amazonaws.com'
peer='Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4'
local=threading.local()
halt=threading.Event()
lock=threading.Lock()
def log(kind,**row):
    with lock:print(json.dumps(dict(kind=kind,t=time.time(),**row)),flush=True)
def get(key):
    if halt.is_set():raise RuntimeError('halt')
    if key!='head' and not re.fullmatch('baguqeera[a-z2-7]{52}',key):raise ValueError('link')
    if not hasattr(local,'c'):local.c=http.client.HTTPSConnection(host,timeout=4)
    h=local.c
    try:
        h.request('GET','/'+key,headers={'User-Agent':'ipfs-accelerator-lab/1'})
        r=h.getresponse()
        if r.status in (401,403,429):halt.set()
        if r.status!=200:raise ValueError(str(r.status))
        data=r.read(1048577)
        if len(data)>1048576:raise ValueError('size')
        if key!='head' and not service.f.verify_block(service.f.decode_cid(key),data):raise ValueError('cid')
        return json.loads(data),len(data)
    except Exception:
        h.close()
        raise
def error(e):
    return str(e) if type(e)==ValueError and str(e) in ('cid','link','size','401','403','404','429') else type(e).__name__
def env_depth(name,default,low=1,high=2000):
    try:
        return max(low,min(high,int(os.getenv(name,str(default)))))
    except ValueError:
        return default

def backfill_depth():
    return env_depth('INTAKE_IPNI_BACKFILL_ADS',400)

def scan_limit(first):
    return backfill_depth() if first else 8

def checkpoint_file():
    return os.getenv('INTAKE_IPNI_CHECKPOINT_FILE','/data/ipni-watcher-checkpoint.json')

def load_checkpoint(path):
    try:
        with open(path) as src:
            key=json.load(src).get('ad','')
    except (OSError,ValueError,TypeError,AttributeError):
        return ''
    return key if key and re.fullmatch('baguqeera[a-z2-7]{52}',key) else ''

def save_checkpoint(path,key):
    if not path or not key or not re.fullmatch('baguqeera[a-z2-7]{52}',key):return
    tmp=path+'.tmp'
    try:
        with open(tmp,'w') as out:json.dump({'ad':key,'t':time.time()},out)
        os.replace(tmp,path)
    except OSError as e:
        log('checkpoint_error',reason=type(e).__name__)

def entries(ad,key,depth=0):
    for page in range(8):
        try:
            try:obj,n=get(key)
            except (http.client.RemoteDisconnected,ConnectionResetError):
                obj,n=get(key)
            hashes=[base64.b64decode(x['/']['bytes']+'===') for x in obj['Entries']]
            nxt=(obj.get('Next') or {}).get('/')
            log('page',ad=ad,key=key,n=n,page=page,depth=depth,more=bool(nxt),mh=[h.hex() for h in hashes])
            if not nxt:return
            key=nxt
        except Exception as e:
            log('page_error',ad=ad,reason=error(e))
            return
    log('page_cap',ad=ad)
def run(sec):
    seen=set()
    end=time.monotonic()+sec
    path=checkpoint_file()
    boundary=load_checkpoint(path)
    log('start',seconds=sec,checkpoint=bool(boundary))
    with cf.ThreadPoolExecutor(2) as pool:
        while time.monotonic()<end and not halt.is_set():
            t=time.monotonic()
            try:
                doc,n=get('head')
                key=doc['head']['/']
                log('head',key=key,n=n)
                first=not seen
                limit=scan_limit(first)
                walk=[]
                for depth in range(limit):
                    if not key or key in seen or (boundary and key==boundary):break
                    a,n=get(key)
                    if a.get('Provider')!=peer:raise ValueError('provider')
                    prev=(a.get('PreviousID') or {}).get('/')
                    remove=a.get('IsRm') is not False
                    ctx=base64.b64decode(a['ContextID']['/']['bytes']+'===')
                    meta=base64.b64decode(a['Metadata']['/']['bytes']+'===')
                    log('ad',ctx_entry=ctx==a['Entries']['/'].encode(),protocol=meta.hex() if len(meta)<8 else 'other',fields=sorted(a),key=key,n=n,prev=prev,depth=depth,remove=remove)
                    seen.add(key)
                    walk.append(key)
                    if not remove:pool.submit(entries,key,a['Entries']['/'],depth)
                    key=prev
                else:
                    if key and key not in seen and not (boundary and key==boundary):log('gap',key=key)
                if walk:
                    # Lag one ad behind the head so a restart re-scans the newest
                    # boundary ad and its entries instead of skipping them.
                    save_checkpoint(path,walk[1] if len(walk)>1 else walk[0])
            except Exception as e:
                log('error',reason=error(e))
                halt.wait(2)
            halt.wait(max(0,1.2-(time.monotonic()-t)))
    log('end',stopped=halt.is_set())
if __name__=='__main__':run(int(sys.argv[1]))
