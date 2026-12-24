"""Measure live direct image retrieval when a past validated metadata root recurs."""
from direct61 import *
import pump_chain,asyncio
def frozen():
    entries={}
    for x in read(folder(52)):
        if x['kind']!='user' or not x['ok']:continue
        val=(x['image'],x['logo_sha'])
        if entries.setdefault(x['meta'],val)!=val:raise ValueError('conflicting reference')
    return entries

async def run():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    d=Path(tempfile.mkdtemp(prefix='index61-',dir=ROOT/'runs'));print(d,flush=True)
    entries=frozen()
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=f,flush=True)
        arms=nodes(stack,d,log,['base','merged'])
        seen=set()
        with cf.ThreadPoolExecutor(12) as pool:
            def emit(**x):
                if 'token' not in x:log(kind='subscription',**x);return
                if x['token'] in seen:return
                seen.add(x['token'])
                log(kind='chain',**x)
                if x['meta'] not in entries:return
                cid,sha=entries[x['meta']]
                a='base' if hashlib.sha256(cid.encode()).digest()[0]%2 else 'merged'
                b='merged' if a=='base' else 'base'
                log(kind='pair',direct=a,group='live',delay=0,image=cid,sha=sha,**x)
                pool.submit(user,'sequential',arms[b][0].ipfs_gateway,x,log,True)
                pool.submit(direct,arms[a][0].ipfs_gateway,x['t0'],x['token'],cid,0,log)
            pump_chain.emit=emit
            try:await pump_chain.run(100,'api.mainnet.solana.com')
            except Exception as exc:log(kind='gap',error=type(exc).__name__)
        log(kind='end',index=len(entries))
if __name__=='__main__':asyncio.run(run())
