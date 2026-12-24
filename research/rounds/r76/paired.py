"""Hong Kong three-way live CID test with a controlled user offset."""
import asyncio,concurrent.futures as cf,contextlib,json,os,subprocess,sys,tempfile,threading,time
from pathlib import Path
import chain,reader,service
from service import f
@contextlib.contextmanager
def arm(d,extra):
    with service.node(d) as (info,api,acc,proc,child):
        other=str(d/'backup.sock') if extra else None
        p=None
        try:
            if extra:
                p=subprocess.Popen([service.BIN/'acceleratord','-socket',other,'-kubo',api],cwd=d)
                for _ in range(100):
                    if p.poll()!=None:raise RuntimeError('child')
                    if Path(other).is_socket():break
                    time.sleep(.04)
                else:raise TimeoutError
            yield ('http://'+info['gateway'],api,acc,other,info['peers'])
        finally:
            if p:service.stop(p)

def request(cfg,c,backup):
    _,api,acc,other,_=cfg
    msg=json.dumps(dict(api=api,cid=c,limit=f.MAX_META_BYTES,metadata=not backup)).encode()
    ack=json.loads(f.unix_post(other if backup else acc,'/v1/warm',msg,{'Content-Type':'application/json'},7,4096))
    if ack.get('cid')!=c or not 1<=ack['blocks']<=64:raise ValueError
    return ack['blocks']

def main(seconds,offset,delay):
    os.umask(0o077)
    d=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix='trial-'))
    print(d,flush=True)
    lock=threading.Lock()
    gate=threading.BoundedSemaphore(2)
    with contextlib.ExitStack() as s:
        out=s.enter_context((d/'events.jsonl').open('x'))
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        nodes=[s.enter_context(arm(d/str(i),i!=2)) for i in range(3)]
        log(kind='start',peers=[a[-1] for a in nodes],offset=offset,delay=delay)
        pool=s.enter_context(cf.ThreadPoolExecutor(48))
        def run(e):
            def wait(at):time.sleep(max(0,at-time.time()))
            def fetch(i,backup=False):
                start=time.time()
                result={}
                try:result['blocks']=request(nodes[i],e['meta'],backup)
                except Exception as ex:result['error']=type(ex).__name__
                finally:
                    if backup:gate.release()
                    log(kind='fetch',token=e['token'],side=i,backup=backup,start=start,**result)
                return result
            j=e['side']
            tasks={i:pool.submit(fetch,i) for i in (1-j,j)}
            wait(e['t0'])
            names=['join','race','demand']
            if j==0:names[:2]=names[1::-1]
            order=[0,1,2]
            k=e['index']%3
            for i in order[k:]+order[:k]:
                pool.submit(reader.user,names[i],nodes[i][0],e,log,True)
            wait(e['t0']+delay/1000)
            if tasks[j].done():why='finished'
            elif not tasks[j].running():why='queued'
            elif not gate.acquire(False):why='budget'
            else:
                why='launch'
                pool.submit(fetch,j,True)
            log(kind='decision',token=e['token'],why=why)
        seen=set();roots=set()
        with cf.ThreadPoolExecutor(8) as scheduler:
            def emit(**x):
                if 'token' not in x:log(kind='subscription',**x);return
                if x['token'] in seen:return
                seen.add(x['token'])
                ok=bool(x['meta'] and x['meta'] not in roots)
                n=len(roots)
                e=dict(x,observed=x['t0'],index=n,side=n%2,eligible=ok)
                e['t0']+=offset/1000
                log(kind='chain',**e)
                if ok:
                    roots.add(x['meta'])
                    scheduler.submit(run,e)
            chain.emit=emit
            asyncio.run(chain.run(seconds,'api.mainnet.solana.com'))
        pool.shutdown(wait=True)
        log(kind='end')
if __name__=='__main__':main(*map(int,sys.argv[1:]))
