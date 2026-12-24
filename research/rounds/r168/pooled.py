"""R169. One bounded window, verified raw CID reuse, persistent connections."""
import asyncio,sys,threading,time,http.client,concurrent.futures as cf
from PIL import ImageChops,ImageStat
from live import fetch,run,log,smallpath,FLAP,FILE
from collections import defaultdict

guard=threading.Lock()
idle=defaultdict(list)
shared={}
def acquire(h):
    with guard:
        while idle[h]:
            at,conn=idle[h].pop()
            if time.monotonic()-at<12:return conn
            conn.close()
    return http.client.HTTPSConnection(h,timeout=5)
def release(h,conn):
    with guard:
        if len(idle[h])<4:idle[h].append((time.monotonic(),conn))
        else:conn.close()

def get(t,h,mode,c):
    key=(h,mode,c)
    with guard:
        job=shared.get(key)
        if not job:shared[key]=cf.Future()
    if job:
        x,value,preview=job.result()
        info=dict(x,shared=True)
        if value is not None:
            info['done']=round((time.monotonic()-t)*1000,2)
        info.pop('preview',None)
        return info,value,None
    path=smallpath(c) if mode=='small' else '/ipfs/'+c
    try:
        x,value,preview=fetch(t,h,path,mode,c,acquire,release)
        if x.get('reuse') and 'error' in x and not x.get('status'):
            x,value,preview=fetch(t,h,path,mode,c)
            x['retry']=True
        with guard:
            future=shared[key]
            if not value or (mode!='small' and not x.get('verified')):del shared[key]
            future.set_result((x,value,preview))
        return x,value,preview
    except Exception as e:
        with guard:shared.pop(key).set_exception(e)
        raise

def measure(t,token,meta):
    out=dict(token=token,meta=meta,sources=[],originals=[])
    try:
        with cf.ThreadPoolExecutor(5) as pool:
            jobs=[pool.submit(get,t,h,'meta',meta) for h in (FLAP,FILE)]
            image=None
            for j in cf.as_completed(jobs):
                x,c,_=j.result()
                out['sources'].append(x)
                if c and not image:
                    image=c
                    out.update(metadata_ms=x['done'],image=c)
                    images=[pool.submit(get,t,h,'full',c) for h in (FLAP,FILE)]
                    small=pool.submit(get,t,'flap.sh','small',c)
            if not image:return
            results=[j.result() for j in images]
            out['originals']=[x for x,v,p in results]
            ok=[r for r in results if r[1] is not None]
            out['small'],thumb,_=small.result()
            if len(set(x['sha'] for x,v,p in ok))>1:
                out['conflict']=True
                return
            if not ok:return
            out['full'],ref,_=min(ok,key=lambda r:r[0]['done'])
            if thumb:
                out['mae']=round(sum(ImageStat.Stat(ImageChops.difference(ref,thumb)).mean)/4,2)
    except Exception as exc:out['error']=type(exc).__name__
    finally:log(out)
if __name__=='__main__':
    with cf.ThreadPoolExecutor(5) as pool:
        asyncio.run(run(int(sys.argv[1]),int(sys.argv[2]),pool,measure))
    for entries in idle.values():
        for _,conn in entries:conn.close()
