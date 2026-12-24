"""Bounded unlabeled shadow preheater. Link to mint only in subsequent analysis."""
import time,sys,os,threading,json,http.client,random,concurrent.futures as cf
from pathlib import Path
import service,probe
from race import fetch
local=threading.local()
halt=threading.Event()
lock=threading.Lock()
def log(**r):
    with lock:print(json.dumps(r),flush=True)
def candidate(key,t,gw,group):
    if halt.is_set():return
    if not hasattr(local,'h'):local.h=http.client.HTTPSConnection('gateway-v3.pinata.cloud',timeout=3)
    x=probe.test(local.h,key,group,t)
    x['classified']=time.time()
    if x.get('status') in (401,403,429):halt.set()
    if x.get('verified') and x.get('image') and not halt.is_set():
        try:
            _,sha,n,_=fetch(gw,x['image'],False,time.time()+6)
            x.update(done=time.time(),sha=sha,size=n)
        except Exception as e:x['fetch_error']=type(e).__name__
    log(**x)
def watch(gw):
    end=time.monotonic()+235
    rng=random.Random(13300+int(sys.argv[1]))
    pending=set()
    seen=set()
    tick=0
    with cf.ThreadPoolExecutor(3) as pool,open('ads.jsonl') as src:
        while not halt.is_set() and not Path('../STOP').exists() and time.monotonic()<end and len(seen)<300:
            pos=src.tell();line=src.readline()
            if not line.endswith('\n'):src.seek(pos);time.sleep(.1);continue
            r=json.loads(line)
            if r['kind']=='end':break
            if r['kind']!='page' or time.time()-r['t']>5:continue
            keys=r['mh']
            if not keys:continue
            if len(keys)>=20:
                pairs=[(rng.choice(keys[:10]),'front'),(rng.choice(keys[10:]),'rest')]
                rng.shuffle(pairs)
            else:pairs=[(rng.choice(keys),'small')]
            for k,group in pairs:
                if k in seen or len(seen)>=300 or halt.is_set():continue
                pending={f for f in pending if not f.done()}
                if len(pending)>=3:break
                time.sleep(max(0,tick-time.monotonic()))
                if halt.is_set() or time.time()-r['t']>5:break
                tick=time.monotonic()+.65
                seen.add(k)
                pending.add(pool.submit(candidate,k,r['t'],gw,group))
    log(end=time.time(),count=len(seen),halted=halt.is_set())
if __name__=='__main__':
    os.umask(0o077)
    service.BIN=Path('pool').resolve()
    d=Path('shadow').resolve()
    d.mkdir()
    with service.node(d) as (info,*_):
        log(start=time.time(),peers=info['peers'])
        watch('http://'+info['gateway'])
