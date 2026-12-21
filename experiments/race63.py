"""R63 independent matched VM readers. Live input and controlled replay stay separate."""
import asyncio,concurrent.futures as cf,contextlib,hashlib,json,os,random,sys,tempfile,threading,time
from pathlib import Path
from live_compare import ROOT,nodes
from image_race import ImageRace,gateway_reader
from index61 import frozen
from research_metrics import read,folder
from ws_user import user
from logo_sources import feed
import pump_chain

def main(live):
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    d=Path(tempfile.mkdtemp(prefix='live63-' if live else 'replay63-',dir=ROOT/'runs'))
    print(d,flush=True)
    with (d/'events.jsonl').open('x') as out,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**row):
            with lock:print(json.dumps(dict(at=time.time(),**row)),file=out,flush=True)
        arms=nodes(stack,d,log,['base','merged'])
        index=frozen() if live else {}
        engines={}
        for k in arms:
            engine=ImageRace(gateway_reader(arms[k][0].ipfs_gateway),str(d/(k+'.sqlite')))
            engines[k]=engine
            stack.callback(engine.close)
            with engine.db:
                engine.db.executemany('INSERT INTO verified_images VALUES (?,?,?)',[(m,*v) for m,v in index.items()])
        pool=stack.enter_context(cf.ThreadPoolExecutor(24))
        def pick(c):return ('base','merged')[hashlib.sha256(c.encode()).digest()[0]%2]
        def hint(meta,image,source):
            status=engines[pick(meta)].offer(image)
            log(kind='hint',meta=meta,image=image,source=source,status=status)
        def get(e,a):
            result=dict(kind='user',arm='race',token=e['token'],meta=e['meta'],t0=e['t0'],ok=False)
            try:
                image,body,path,flight=engines[a].resolve(e['meta'],10-(time.time()-e['t0']))
                ms=(time.time()-e['t0'])*1000
                result.update(image=image,logo_sha=hashlib.sha256(body).hexdigest(),path=path,flight=flight,logo_end=ms,ok=ms<=10000)
            except Exception as exc:result['error']=type(exc).__name__
            log(**result)
        def pair(e,group):
            a=pick(e['meta']);b='base' if a=='merged' else 'merged'
            log(kind='pair',token=e['token'],meta=e['meta'],t0=e['t0'],group=group,node=a)
            return pool.submit(user,'control',arms[b][0].ipfs_gateway,e,log,True),pool.submit(get,e,a)
        async def observe():
            seen=set()
            def signal(**r):
                if r['kind']=='ws':
                    log(kind='signal',images=len(r['images']))
                    if len(r['images'])==1 and r['meta']:hint(r['meta'],r['images'][0],'PumpDev')
                else:log(**r)
            def emit(**e):
                if 'token' not in e:log(kind='subscription',**e);return
                if e['token'] in seen:return
                seen.add(e['token'])
                log(kind='chain',**e)
                if e['meta']:pair(e,'prior' if e['meta'] in index else 'other')
            pump_chain.emit=emit
            task=asyncio.create_task(feed('PumpDev','wss://pumpdev.io/ws',signal))
            try:await pump_chain.run(110,'api.mainnet.solana.com')
            except Exception as exc:log(kind='gap',error=type(exc).__name__)
            finally:
                task.cancel()
                await asyncio.gather(task,return_exceptions=True)
        if live:asyncio.run(observe())
        else:
            unique={}
            for r in read(folder(52)):
                if r.get('ok'):unique.setdefault(r['image'],r)
            records=list(unique.values())
            random.Random(63).shuffle(records)
            for i,r in enumerate(records[:48]):
                group=('plain','exact','wrong','late')[i%4]
                e=dict(token=r['token'],meta=r['meta'],t0=time.time())
                if group in ('exact','wrong'):hint(e['meta'],r['image'] if group=='exact' else records[60+i]['image'],group)
                jobs=pair(e,group)
                if group=='late':
                    time.sleep(.1)
                    hint(e['meta'],r['image'],group)
                for job in jobs:job.result()
        pool.shutdown()
        log(kind='end')
if __name__=='__main__':main(sys.argv[1]=='live')
