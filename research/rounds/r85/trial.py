import asyncio,contextlib,concurrent.futures as cf,json,os,sys,tempfile,threading,time
from pathlib import Path
import service,chain,reader
def main(sec,mode):
    os.umask(0o077)
    service.BIN=Path.cwd()
    d=Path(tempfile.mkdtemp(prefix=mode+'-',dir=Path.cwd()))
    print(d,flush=True)
    arms=['base','retry'] if mode=='ab' else ['single']
    seen=set()
    lock=threading.Lock()
    gw={}
    with contextlib.ExitStack() as stack:
        stream=stack.enter_context((d/'events.jsonl').open('x'))
        def log(**r):
            with lock:print(json.dumps(r),file=stream,flush=True)
        for a in arms:
            work=d/a/'demand'
            work.mkdir(parents=True)
            if a=='retry':(work/'retry85').touch()
            info,*_=stack.enter_context(service.node(d/a))
            gw[a]='http://'+info['gateway']
            log(kind='node',arm=a,peers=info['peers'])
        pool=stack.enter_context(cf.ThreadPoolExecutor(18))
        def later(r):
            time.sleep(max(0,r['t0']+.2-time.time()))
            reader.user('later',gw['single'],dict(r,t0=time.time()),log,True)
        def emit(**r):
            if 'token' not in r:return log(kind='subscription',**r)
            if r['token'] in seen:return
            seen.add(r['token'])
            log(kind='chain',token=r['token'],t0=r['t0'],meta=r['meta'])
            if not r['meta']:return
            for a in (arms if len(seen)%2 else arms[::-1]):
                pool.submit(reader.user,a,gw[a],r,log,True)
            if mode=='join':pool.submit(later,r)
        chain.emit=emit
        asyncio.run(chain.run(sec,'api.mainnet.solana.com'))
    print(len(seen),flush=True)
if __name__=='__main__':
    assert sys.argv[2] in ('ab','join')
    main(int(sys.argv[1]),sys.argv[2])
