"""Controlled two-node live comparison, using independent R52 processed timestamps."""
from research_metrics import folder
from live_compare import ROOT,nodes,fetchd
from ws_user import user
from logo_sources import feed
import json,os,time,asyncio,contextlib,tempfile,threading,hashlib,http.client,concurrent.futures as cf
from pathlib import Path
def pick(cid):
    return ('base','merged')[hashlib.sha256(('R60|'+cid).encode()).digest()[0]%2]

class Mirror:
    """One reusable public gateway connection. Drop surplus speculative requests."""
    def __init__(self,log):
        self.log=log
        self.conn=http.client.HTTPSConnection('ipfs.filebase.io',timeout=3)
        self.slot=threading.Lock()
        self.disabled=False
    def submit(self,pool,api,cid):
        if self.disabled or not self.slot.acquire(False):return False
        pool.submit(self.warm,api,cid)
        return True
    def warm(self,api,cid):
        start=time.monotonic()
        status=0
        previous=self.conn.sock is not None
        reason='miss'
        try:
            parsed=fetchd.decode_cid(cid)
            if not parsed:return
            raw=parsed[0]==fetchd.CODEC_RAW
            target='/ipfs/'+cid+('' if raw else '?format=car&dag-scope=all')
            headers={'User-Agent':'ipfs-accelerator-research/1.0'}
            if not raw:headers.update(fetchd.CAR_ACCEPT)
            self.conn.request('GET',target,headers=headers)
            r=self.conn.getresponse()
            status=r.status
            if status in (401,403,429):self.disabled=True
            if status!=200:
                self.conn.close();return
            limit=fetchd.MAX_META_BYTES+(0 if raw else 262144)
            b=r.read(limit+1)
            if len(b)>limit:
                self.conn.close();reason='oversize';return
            if raw:
                if not fetchd.verify_block(parsed,b):reason='mismatch';return
                fetchd.ipfs_block_put(api,b,'raw')
            else:
                if fetchd.verify_car(b,parsed):reason='invalid_car';return
                fetchd.ipfs_dag_import(api,b)
            reason='verified'
        except Exception as e:
            self.conn.close();reason=type(e).__name__
        finally:
            self.log(kind='gateway',cid=cid,status=status,reuse=previous,reason=reason,ms=(time.monotonic()-start)*1000)
            self.slot.release()

async def run(seconds=165):
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    d=Path(tempfile.mkdtemp(prefix='final60-',dir=ROOT/'runs'));print(d,flush=True)
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**v):
            with lock:print(json.dumps(dict(at=time.time(),**v)),file=f,flush=True)
        order=['base','merged']
        arms=nodes(stack,d,log,order,trace51=True)
        m=Mirror(log)
        stack.callback(m.conn.close)
        users=stack.enter_context(cf.ThreadPoolExecutor(28))
        spec=stack.enter_context(cf.ThreadPoolExecutor(4))
        cap=threading.BoundedSemaphore(2)
        def offer(a,cid):
            try:
                fetchd.direct_warm(a.accelerator_socket,a.ipfs_api,cid,fetchd.MAX_META_BYTES,6.5)
                log(kind='warm',cid=cid,ok=True)
            except Exception as e:log(kind='warm',cid=cid,ok=False,error=type(e).__name__)
            finally:cap.release()
        seen=set()
        def notify(**v):
            log(**v)
            if v['kind']!='ws':return
            c=v['meta']
            if not c or c in seen:return
            seen.add(c)
            arm=pick(c);a=arms[arm][0]
            direct=cap.acquire(False)
            if direct:spec.submit(offer,a,c)
            http=m.submit(spec,a.ipfs_api,c)
            log(kind='offer',arm=arm,cid=c,direct=direct,http=http)
        feeder=asyncio.create_task(feed('PumpDev','wss://pumpdev.io/ws',notify))
        try:
            await asyncio.sleep(3)
            start=time.time()
            log(kind='start',t=start)
            with (folder(52)/'events.jsonl').open() as src:
                while time.time()-start<seconds:
                    pos=src.tell()
                    line=src.readline()
                    if not line.endswith('\n'):
                        src.seek(pos);await asyncio.sleep(.005);continue
                    r=json.loads(line)
                    if r['kind'] in ('stop','end'):break
                    if r['kind']!='chain' or r['t0']<start:continue
                    a=pick(r['meta'])
                    log(kind='pair',token=r['token'],warm=a,meta=r['meta'],t0=r['t0'])
                    for k in order:users.submit(user,k,arms[k][0].ipfs_gateway,r,log,True)
            log(kind='stop')
            await asyncio.sleep(3)
        finally:
            feeder.cancel()
            await asyncio.gather(feeder,return_exceptions=True)
        users.shutdown()
        spec.shutdown()
        log(kind='end')
if __name__=='__main__':asyncio.run(run())
