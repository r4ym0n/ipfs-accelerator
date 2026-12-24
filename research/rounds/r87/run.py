import asyncio,contextlib,concurrent.futures as cf,json,os,sys,tempfile,threading,time
from pathlib import Path
import service,chain,reader
def main(mode):
    service.BIN=Path.cwd()
    d=Path(tempfile.mkdtemp(prefix=mode+'-',dir=Path.cwd()))
    print(d,flush=True)
    jobs=json.loads(Path('jobs.json').read_text())
    arms=['base'] if mode=='join' else ['base','rolling']
    if mode=='reverse':jobs.reverse();arms.reverse()
    lock=threading.Lock()
    gw={}
    with contextlib.ExitStack() as stack:
        stream=stack.enter_context((d/'events.jsonl').open('x'))
        def log(**r):
            with lock:print(json.dumps(r),file=stream,flush=True)
        for a in arms:
            work=d/a/'demand'
            work.mkdir(parents=True)
            if a=='rolling':(work/'rolling').touch()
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
        if mode=='live':
            chain.emit=emit
            asyncio.run(chain.run(90,'api.mainnet.solana.com'))
        else:
            if mode=='join':trace=stack.enter_context((d/'base/demand/peer.jsonl').open())
            for i,j in enumerate(jobs):
                t=time.time()
                tasks=emit(token=j['token'],meta=j['meta'],t0=t)
                if mode=='join':
                    threshold=[1,j['size']//2][i%2]
                    written=0
                    while not tasks[0].done() and time.time()-t<6:
                        pos=trace.tell()
                        line=trace.readline()
                        if not line.endswith('\n'):
                            trace.seek(pos);time.sleep(.002);continue
                        row=json.loads(line)
                        if row.get('root')!=j['expected'] or row['put']==row['root']:continue
                        written+=row['size']
                        if written>=threshold:
                            stamp=time.time()
                            log(kind='trigger',token=j['token'],threshold=threshold,at=stamp,written=written)
                            tasks.append(pool.submit(reader.user,'later',gw['base'],dict(token=j['token'],meta=j['meta'],t0=stamp),log,True))
                            break
                for task in tasks:task.result()
    print(mode,len(seen),flush=True)
if __name__=='__main__':
    os.umask(0o077)
    for mode in sys.argv[1:]:
        assert mode in ('join','forward','reverse','live')
        main(mode)
