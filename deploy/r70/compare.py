"""Read independent processed launches from a plain on-demand node and the live service."""
from service import node
from reader import user
import chain
import json,sys,threading,time,asyncio,os,tempfile,concurrent.futures as cf,http.client
from pathlib import Path

def snap(port):
    c=http.client.HTTPConnection('127.0.0.1',port,timeout=3)
    try:
        c.request('GET','/health')
        v=json.loads(c.getresponse().read())
        return dict(counters=v['counters'],queue=v['queue'],uptime=v['uptime_s'])
    finally:c.close()

def main(path,seconds):
    os.umask(0o077)
    info=json.loads((path/'ready.json').read_text())
    d=Path(tempfile.mkdtemp(prefix='ab-',dir=path))
    print(d,flush=True)
    with (d/'events.jsonl').open('x') as out,node(d) as (other,*_):
        lock=threading.Lock()
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        log(kind='start',control=other['peers'],warm=info['peers'],**snap(info['port']))
        seen=set()
        with cf.ThreadPoolExecutor(24) as pool:
            def emit(**x):
                if 'token' not in x:log(kind='subscription',**x);return
                if x['token'] in seen:return
                seen.add(x['token'])
                log(kind='chain',**x)
                if x['meta']:
                    for name,cfg in [('warm',info),('control',other)]:
                        pool.submit(user,name,'http://'+cfg['gateway'],x,log,True)
            chain.emit=emit
            async def collect():
                t=time.monotonic()+seconds
                for _ in range(4):
                    if t<=time.monotonic():break
                    try:
                        await chain.run(t-time.monotonic(),'api.mainnet.solana.com')
                        break
                    except Exception as e:
                        status=getattr(getattr(e,'response',None),'status_code',None)
                        log(kind='gap',error=type(e).__name__,status=status)
                        if status in (401,403,429):break
                        await asyncio.sleep(3)
            asyncio.run(collect())
        log(kind='end',**snap(info['port']))
if __name__=='__main__':main(Path(sys.argv[1]).resolve(),int(sys.argv[2]))
