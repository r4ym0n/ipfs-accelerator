"""Two-stage foreground race between trusted loopback lab gateways only."""
import http.client,hashlib,time,json,concurrent.futures as cf
import service
def fetch(gw,c,meta,end):
    assert gw.startswith('http://127.0.0.1:') and gw.split(':')[-1].isdigit()
    left=end-time.time()
    if left<=0:raise TimeoutError()
    conn=http.client.HTTPConnection(gw[7:],timeout=left)
    try:
        conn.request('GET','/ipfs/'+c)
        res=conn.getresponse()
        if res.status!=200:raise ValueError()
        lim=1<<20 if meta else 5<<20
        data=res.read(lim+1)
        if not data or len(data)>lim or res.length not in (None,0):raise ValueError()
        if meta:
            obj=json.loads(data)
            image=service.root(obj.get('image')) if isinstance(obj,dict) else ''
            if not image:raise ValueError()
        else:
            image=c
            if not service.f.looks_like_image(data):raise ValueError()
        return image,hashlib.sha256(data).hexdigest(),len(data),(res.getheader('X-Accelerator-Flight') or res.getheader('X-Lab-Flight'))
    finally:conn.close()
def race(pool,gw,r,log):
    t=r['t0'];end=t+10
    x=dict(kind='user',token=r['token'],arm='race',t0=t,meta=r['meta'],ok=False)
    try:
        for stage in ('metadata','logo'):
            x['step']=stage
            c=x['meta'] if stage=='metadata' else x['image']
            start=time.time()
            x[stage+'_start']=(start-t)*1000
            if start>=end:raise TimeoutError()
            futures={pool.submit(fetch,gw[a],c,stage=='metadata',end):a for a in ['warm','pool']}
            try:
                for f in cf.as_completed(futures,timeout=max(0,end-time.time())):
                    try:im,digest,size,state=f.result()
                    except Exception:continue
                    if time.time()>end:raise TimeoutError()
                    x['image']=im
                    x[stage+'_sha']=digest
                    x[stage+'_bytes']=size
                    x[stage+'_flight']=state
                    x[stage+'_winner']=futures[f]
                    x[stage+'_end']=(time.time()-t)*1000
                    break
                else:raise ValueError()
            finally:
                for f in futures:f.cancel()
        x['ok']=x['logo_end']<=10000
    except Exception as exc:x['error']=type(exc).__name__
    finally:log(**x)
