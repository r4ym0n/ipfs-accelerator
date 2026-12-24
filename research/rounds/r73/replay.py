from service import node, f as fetchd
from reader import user
from pathlib import Path
import time,os,http.client,threading,tempfile,hashlib,json,sys,concurrent.futures as cf,random
def main():
    os.umask(0o077)
    events=list(map(json.loads,Path(sys.argv[1]).read_text().splitlines()))
    assert events[-1]['kind']=='end'
    jobs=[];seen=set()
    for e in events:
        if e.get('arm')=='control' and e['ok'] and e['image'] not in seen:
            jobs.append(e);seen.add(e['image'])
    random.Random(73).shuffle(jobs)
    d=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix='pair-'))
    print(d,len(jobs),flush=True)
    with node(d/'a') as (a,*_),node(d/'b') as (b,*_),cf.ThreadPoolExecutor(2) as pool,(d/'pairs.jsonl').open('x') as out:
        print(a['peers'],b['peers'],flush=True)
        gw=['http://'+v['gateway'] for v in [a,b]]
        for i,e in enumerate(jobs[:40]):
            r={}
            def log(**x):r[x['arm']]=x
            t=time.time()
            ev=dict(token=e['token'],meta=e['meta'],t0=t)
            task=pool.submit(user,'seq',gw[i%2],ev,log,True)
            direct(gw[1-i%2],t,e['token'],e['image'],0,log)
            task.result()
            print(json.dumps(dict(r,ref=e['logo_sha'],side=i%2)),file=out,flush=True)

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

if __name__=="__main__":main()
