import asyncio,contextlib,concurrent.futures as cf,json,os,sys,tempfile,threading,time
from pathlib import Path
import service,chain,reader
from race import race
import httpsleg,push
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
            service.BIN=Path.cwd()/a
            info,*_=stack.enter_context(service.node(d/a))
            gw[a]='http://'+info['gateway']
            log(kind='node',arm=a,peers=info['peers'])
        pool=stack.enter_context(cf.ThreadPoolExecutor(16))
        http={a:stack.enter_context(cf.ThreadPoolExecutor(4,thread_name_prefix=a)) for a in ('base','race')}
        workers=stack.enter_context(cf.ThreadPoolExecutor(4))
        seen=set()
        def emit(**r):
            if 'token' not in r:return log(kind='subscription',**r)
            if r['token'] in seen:return
            seen.add(r['token'])
            log(kind='chain',token=r['token'],t0=r['t0'],meta=r['meta'],uri_kind=r['uri_kind'])
            if not r['meta']:
                if r.get('ref'):
                    return [http[a].submit(httpsleg.read,a,gw,r,log) for a in (['base','race'] if len(seen)%2 else ['race','base'])]
                return []
            calls=[(reader.user,'base',gw['base'],r,log,True),(reader.user,'race',gw['pool'],r,log,True)]
            return [pool.submit(*call) for call in (calls if len(seen)%2 else calls[::-1])]
        httpsleg.reset()
        time.sleep(5)
        chain.emit=emit
        asyncio.run(push.run(chain,gw['pool'],workers,log,sec))
    print(mode,len(seen),flush=True)
if __name__=='__main__':
    os.umask(0o077)
    sec=int(sys.argv[1])
    for mode in sys.argv[2:]:
        assert mode in ('std','rev')
        main(mode)
