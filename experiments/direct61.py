"""Real gateway reads, controlled availability of a previously verified image root."""
from live_compare import ROOT,nodes,fetchd
from research_metrics import read,folder
from ws_user import user,root
import os,time,http.client,hashlib,contextlib,threading,tempfile,json,random,concurrent.futures as cf
from pathlib import Path

def jobs():
    rows=read(ROOT/'runs/projected-r44','public.jsonl')
    strict={(r['m'][0],r['c'][0]) for r in rows if r['kind']=='public_fields' and len(set(r['m']))==len(set(r['c']))==1}
    data=[dict(token=r['m'],meta=r['meta'],image=r['c'],group='stream',delay=0) for r in rows if r['kind']=='pump.fun' and (r['m'],r['c']) in strict]
    assert len(data)==7
    seen={x['image'] for x in data}
    pool=[]
    for x in read(folder(52)):
        if x['kind']=='user' and x['ok'] and x['image'] not in seen:
            seen.add(x['image'])
            pool.append(x)
    rng=random.Random(61);rng.shuffle(pool)
    for i,x in enumerate(pool[:60]):
        data.append(dict(token=x['token'],meta=x['meta'],image=x['image'],sha=x['logo_sha'],group='known',delay=(i%2)*100))
    assert len(data)==len({x['meta'] for x in data})==67
    for i,x in enumerate(data):
        x['direct']='base' if (i//2)%2 else 'merged'
        assert root(x['image'])==x['image']
    rng.shuffle(data)
    return data

def direct(gw,t0,token,image,delay,log):
    out=dict(kind='user',arm='direct',token=token,image=image,t0=t0,ok=False)
    def ms():return (time.time()-t0)*1000
    time.sleep(max(0,(delay-ms())/1000))
    c=http.client.HTTPConnection(gw.removeprefix('http://'),timeout=max(.01,10-ms()/1000))
    try:
        out['logo_start']=ms()
        c.request('GET','/ipfs/'+image)
        r=c.getresponse()
        if r.status!=200:raise ValueError('status')
        size=r.length
        first=r.read(1);out['logo_first']=ms()
        data=first+r.read(5<<20)
        out['logo_end']=ms()
        if len(data)>5<<20 or size not in (None,len(data)) or not fetchd.looks_like_image(data):raise ValueError('invalid')
        out['logo_sha']=hashlib.sha256(data).hexdigest()
        if out['logo_end']>10000:raise TimeoutError
        out['ok']=True
    except Exception as e:out['error']=type(e).__name__
    finally:c.close();log(**out)

def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    samples=jobs()
    d=Path(tempfile.mkdtemp(prefix='direct61-',dir=ROOT/'runs'));print(d,flush=True)
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**kw):
            with lock:print(json.dumps(dict(at=time.time(),**kw)),file=f,flush=True)
        arms=nodes(stack,d,log,['base','merged'])
        with cf.ThreadPoolExecutor(2) as pool:
            for x in samples:
                a=x['direct'];b='merged' if a=='base' else 'base'
                t=time.time()
                log(kind='pair',t0=t,**x)
                ev=dict(token=x['token'],t0=t,meta=x['meta'])
                task=pool.submit(user,'sequential',arms[b][0].ipfs_gateway,ev,log,True)
                other=pool.submit(direct,arms[a][0].ipfs_gateway,t,x['token'],x['image'],x['delay'],log)
                task.result();other.result()
        log(kind='end')
if __name__=='__main__':main()
