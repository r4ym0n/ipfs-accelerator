"""Live HTTP-only cohort. URLs stay in memory. Compare identical readers on independent tasks."""
import asyncio,concurrent.futures as cf,contextlib,hashlib,http.client,ipaddress,json,os,socket,ssl,sys,tempfile,threading,time
from pathlib import Path
from urllib.parse import urlsplit
from live_compare import ROOT,nodes,fetchd
import pump_chain,ws_user

class PublicTLS(http.client.HTTPSConnection):
    def connect(self):
        records=socket.getaddrinfo(self.host,443,type=socket.SOCK_STREAM)
        candidates=[r for r in records if r[0]==socket.AF_INET and ipaddress.ip_address(r[4][0]).is_global and not ipaddress.ip_address(r[4][0]).is_multicast]
        if not candidates:raise ValueError('address')
        raw=socket.create_connection(candidates[0][4],timeout=self.timeout)
        try:self.sock=self._context.wrap_socket(raw,server_hostname=self.host)
        except Exception:
            raw.close()
            raise

def target(ref):
    if not isinstance(ref,str) or len(ref)>2048 or not ref.isascii() or any(ord(x)<=32 for x in ref):return
    try:u=urlsplit(ref)
    except ValueError:return
    if u.scheme=='https' and u.hostname in {'storage.googleapis.com','meta.thecompanysol.fun','axiom-sol-v2.sfo3.cdn.digitaloceanspaces.com','pbs.twimg.com'} and u.netloc==u.hostname and not u.query and not u.fragment and u.path.startswith('/') and not u.path.startswith('//'):
        return u

def fetch(ref,role):
    u=target(ref)
    if not u:raise ValueError('unsupported_'+role)
    c=PublicTLS(u.hostname,timeout=4)
    try:
        c.request('GET',u.path,headers={'User-Agent':'ipfs-accelerator-lab/1'})
        r=c.getresponse()
        if r.status!=200:raise ValueError('status_'+str(r.status))
        limit=(1 if role=='meta' else 5)<<20
        length=r.length
        data=r.read(limit+1)
        if not data or len(data)>limit or length not in (None,len(data)):raise ValueError('size')
        if role=='image' and not fetchd.looks_like_image(data):raise ValueError('image_format')
        if role=='meta' and not isinstance(json.loads(data),dict):raise ValueError('json')
        return data
    finally:c.close()

class Flights:
    """Only coalesce concurrent requests. No storage of completed HTTP responses."""
    def __init__(self,pool):
        self.pool=pool
        self.lock=threading.RLock()
        self.active={}
    def start(self,ref,role):
        key=(ref,role)
        with self.lock:
            if key in self.active:return self.active[key],True
            if len(self.active)>=12:raise ValueError('busy')
            f=self.active[key]=self.pool.submit(fetch,ref,role)
            def done(_):
                with self.lock:self.active.pop(key,None)
            f.add_done_callback(done)
            return f,False

def main(seconds):
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1')
    run=Path(tempfile.mkdtemp(dir=ROOT/'runs',prefix='http-'))
    print(run,flush=True)
    with contextlib.ExitStack() as stack:
        out=stack.enter_context(open(run/'events.jsonl','x'))
        lock=threading.Lock()
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        arms=nodes(stack,run,log,['demand','merged'])
        net=stack.enter_context(cf.ThreadPoolExecutor(12))
        pool=stack.enter_context(cf.ThreadPoolExecutor(20))
        shared=Flights(net)
        def process(arm,token,t0,ref):
            row=dict(kind=arm,token=token,t0=t0,ok=False)
            def ms():return round((time.time()-t0)*1000,2)
            def get(addr,role):
                row['stage']=role
                if arm=='demand':return fetch(addr,role)
                f,join=shared.start(addr,role)
                row[role+'_join']=join
                return f.result(timeout=max(.001,10-ms()/1000))
            try:
                data=get(ref,'meta')
                row.update(meta_ms=ms(),meta_sha=hashlib.sha256(data).hexdigest())
                addr=json.loads(data).get('image')
                c=ws_user.root(addr)
                row.update(stage='image',ipfs=bool(c))
                if c:
                    args=arms['merged' if arm=='warm' else arm][0]
                    if arm=='warm':
                        fetchd.direct_warm(args.accelerator_socket,args.ipfs_api,c,4<<20,6)
                        row.update(ok=True)
                        return
                    conn=http.client.HTTPConnection(args.ipfs_gateway[7:],timeout=max(.001,10-ms()/1000))
                    try:
                        conn.request('GET','/ipfs/'+c)
                        resp=conn.getresponse()
                        row['flight']=resp.getheader('X-Lab-Flight')
                        data=resp.read((5<<20)+1)
                        if resp.status!=200 or not fetchd.looks_like_image(data):raise ValueError('ipfs_image')
                    finally:conn.close()
                else:
                    u=target(addr)
                    if u:row['image_host']=u.hostname
                    data=get(addr,'image')
                row.update(sha=hashlib.sha256(data).hexdigest())
                row["ok"]=ms()<=10000
            except Exception as e:
                row['error']=str(e) if type(e)==ValueError and str(e).split('_')[0] in ('unsupported','status','image','address','size','busy','json','ipfs') else type(e).__name__
            finally:log(**row,total=ms())
        seen=set()
        warm=set()
        def ingest(name,t,mint,uri,img):
            u=target(uri)
            if u and not ws_user.root(uri) and (mint,uri) not in warm:
                warm.add((mint,uri))
                log(kind='signal',source=name,t0=t,token=mint,uri_hash=hashlib.sha256(uri.encode()).hexdigest())
                pool.submit(process,'warm',mint,t,uri)
        def emit(**x):
            if 'token' not in x:return
            token=x['token']
            if token in seen:return
            seen.add(token)
            ref=x.pop('ref',None)
            u=target(ref)
            log(kind='request',supported=bool(u),host=u.hostname if u else None,**x)
            if u:
                order=['merged','demand']
                if len(seen)%2:order.reverse()
                for k in order:pool.submit(process,k,token,x['t0'],ref)
        pump_chain.emit=emit
        async def run_feed():
            feed=asyncio.create_task(ws_user.signals(ingest,log))
            try:
                await asyncio.sleep(3)
                await pump_chain.run(seconds,'api.mainnet.solana.com',include_http=True)
            finally:
                feed.cancel()
                await asyncio.gather(feed,return_exceptions=True)
        asyncio.run(run_feed())
        pool.shutdown(wait=True)
        log(kind='end',n=len(seen))
if __name__=='__main__':main(int(sys.argv[1]))
