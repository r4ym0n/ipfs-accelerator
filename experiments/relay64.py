"""Independent discovery node, measured against the chain reader without injecting hints."""
from live_compare import ROOT,nodes
from logo_sources import collect
from image_race import gateway_reader,ImageRace,root
from index61 import frozen
import concurrent.futures as cf,contextlib,json,os,tempfile,time,threading,asyncio
from pathlib import Path
def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    d=Path(tempfile.mkdtemp(prefix='relay64-',dir=ROOT/'runs'));print(d,flush=True)
    prior=frozen()
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**v):
            with lock:print(json.dumps(dict(at=time.time(),**v)),file=f,flush=True)
        arms=nodes(stack,d,log,['base','merged'])
        gw=lambda a:arms[a][0].ipfs_gateway
        engine=ImageRace(gateway_reader(gw('merged')),':memory:')
        stack.callback(engine.close)
        users=stack.enter_context(cf.ThreadPoolExecutor(16))
        readers=stack.enter_context(cf.ThreadPoolExecutor(4))
        seen=set()
        def read(x):
            try:
                image,mode=engine._get('meta',x['meta'],time.monotonic()+6)
                log(kind='derived',token=x['token'],meta=x['meta'],image=image,mode=mode)
            except Exception as exc:log(kind='failed',token=x['token'],error=type(exc).__name__)
        def observe(**x):
            log(**x)
            if x['kind']!='ws' or not root(x['meta']):return
            k=(x['token'],x['meta'])
            if k in seen:return
            seen.add(k)
            if x['meta'] in prior:
                log(kind='cached',token=k[0],meta=k[1],image=prior[k[1]][0])
            readers.submit(read,x)
        try:asyncio.run(collect(125,observe,gw('base'),users))
        except Exception as e:log(kind='gap',error=type(e).__name__)
        users.shutdown();readers.shutdown()
        log(kind='end')
if __name__=='__main__':main()
