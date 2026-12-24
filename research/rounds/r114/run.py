import asyncio,contextlib,concurrent.futures as cf,json,os,sys,tempfile,threading,time
from pathlib import Path
import service,chain,reader
from race import race
import httpsleg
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
        ready=json.loads(Path('/var/lib/ipfs-preheat70/ready.json').read_text())
        assert ready['gateway'].split(':')[0]=='127.0.0.1' and ready['gateway'].split(':')[1].isdigit()
        gw['warm']='http://'+ready['gateway']
        io=stack.enter_context(cf.ThreadPoolExecutor(24))
        seen=set()
        def emit(**r):
            if 'token' not in r:return log(kind='subscription',**r)
            if r['token'] in seen:return
            seen.add(r['token'])
            log(kind='chain',token=r['token'],t0=r['t0'],meta=r['meta'],uri_kind=r['uri_kind'])
            if not r['meta']:
                if r.get('ref'):
                    return [pool.submit(httpsleg.read,a,gw,r,log) for a in (['base','race'] if len(seen)%2 else ['race','base'])]
                return []
            calls=[(reader.user,'base',gw['base'],r,log,True),(race,io,gw,r,log)]
            return [pool.submit(*call) for call in (calls if len(seen)%2 else calls[::-1])]
        httpsleg.reset()
        time.sleep(5)
        chain.emit=emit
        asyncio.run(chain.run(sec,'api.mainnet.solana.com',include_http=True))
    print(mode,len(seen),flush=True)
if __name__=='__main__':
    os.umask(0o077)
    sec=int(sys.argv[1])
    for mode in sys.argv[2:]:
        assert mode in ('std','rev')
        main(mode)
