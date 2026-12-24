import asyncio,contextlib,concurrent.futures as cf,json,os,sys,tempfile,threading,time
from pathlib import Path
import service,chain,reader
def main(mode):
    service.BIN=Path.cwd()
    d=Path(tempfile.mkdtemp(prefix=mode+'-',dir=Path.cwd()))
    print(d,flush=True)
    arms=['base','pool']
    if mode=='rev':arms.reverse()
    lock=threading.Lock()
    gw={}
    with contextlib.ExitStack() as stack:
        stream=stack.enter_context((d/'events.jsonl').open('x'))
        def log(**r):
            with lock:print(json.dumps(r),file=stream,flush=True)
        for a in arms:
            work=d/a/'demand'
            work.mkdir(parents=True)
            if a=='pool':(work/'pool').touch()
            info,*_=stack.enter_context(service.node(d/a))
            gw[a]='http://'+info['gateway']
            log(kind='node',arm=a,peers=info['peers'])
        pool=stack.enter_context(cf.ThreadPoolExecutor(16))
        seen=set()
        def emit(**r):
            if 'token' not in r:return log(kind='subscription',**r)
            if r['token'] in seen:return
            seen.add(r['token'])
            log(kind='chain',token=r['token'],t0=r['t0'],meta=r['meta'])
            if not r['meta']:return []
            return [pool.submit(reader.user,a,gw[a],r,log,True) for a in (arms if len(seen)%2 else arms[::-1])]

        time.sleep(5)
        chain.emit=emit
        asyncio.run(chain.run(sec,'api.mainnet.solana.com'))
    print(mode,len(seen),flush=True)
if __name__=='__main__':
    os.umask(0o077)
    sec=int(sys.argv[1])
    for mode in sys.argv[2:]:
        assert mode in ('std','rev')
        main(mode)
