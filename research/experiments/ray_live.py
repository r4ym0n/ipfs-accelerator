"""Read a real browser event log as it is flushed. No lookahead or filtering by future requests."""
import sys
import concurrent.futures as cf,contextlib,hashlib,http.client,json,os,queue,subprocess,tempfile,threading,time
from pathlib import Path
from live_compare import ROOT,nodes,fetchd
from ws_user import root

def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1')
    run=Path(tempfile.mkdtemp(dir=ROOT/'runs',prefix='ray-live-'))
    print(run,flush=True)
    with contextlib.ExitStack() as stack:
        out=stack.enter_context(open(run/'events.jsonl','x'))
        lock=threading.Lock()
        def log(**r):
            with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        retry='--retry-busy' in sys.argv
        arms=nodes(stack,run,log,['demand','merged'] if retry else ['merged','demand'])
        log(kind='config',retry=retry)
        early=arms['merged'][0]
        q=queue.Queue(128)
        def warm():
            while True:
                item=q.get()
                if item is None:return
                c,t=item
                if time.time()-t>3:
                    log(kind='expired',cid=c)
                    continue
                start=time.time()
                tries=0
                status='no_time'
                while True:
                    tries+=1
                    try:
                        fetchd.direct_warm(early.accelerator_socket,early.ipfs_api,c,fetchd.MAX_IMAGE_BYTES,6.5)
                        status='ok'
                    except OSError as exc:
                        status=str(exc) if str(exc) in ('local RPC 503','local RPC 502','local RPC 400') else type(exc).__name__
                    except Exception as exc:status=type(exc).__name__
                    if not retry or status!='local RPC 503' or time.time()-t>=2.8:break
                    time.sleep(min(.18,.025*2**min(tries,3)))
                log(kind='warm',cid=c,start=start,ok=status=='ok',result=status,tries=tries)
        def read(name,c,t):
            r=dict(kind='read',cid=c,t0=t,start=time.time(),arm=name,ok=False)
            conn=http.client.HTTPConnection(arms[name][0].ipfs_gateway[7:],timeout=10)
            try:
                conn.request('GET','/ipfs/'+c)
                resp=conn.getresponse()
                r.update(state=resp.getheader('X-Lab-Flight'),status=resp.status)
                expected=resp.length
                body=resp.read((5<<20)+1)
                ms=(time.time()-t)*1000
                r.update(ms=ms,ok=ms<=10000 and resp.status==200 and expected in (len(body),None) and fetchd.looks_like_image(body),sha=hashlib.sha256(body).hexdigest())
            except Exception as e:r.update(error=type(e).__name__)
            finally:
                conn.close()
                log(**r)
        workers=stack.enter_context(cf.ThreadPoolExecutor(4))
        users=stack.enter_context(cf.ThreadPoolExecutor(80))
        for _ in range(4):workers.submit(warm)
        path=run/'ray.jsonl'
        hints=set();seen=set()
        try:
            with subprocess.Popen([ROOT/'.browser-env/bin/python',ROOT/'research/experiments/public_pages.py',run,'firefox','26','ray'],cwd=ROOT) as proc:
                while not path.exists() and proc.poll() is None:time.sleep(.01)
                with path.open() as f:
                    while True:
                        pos=f.tell()
                        line=f.readline()
                        if not line.endswith('\n'):
                            if proc.poll() is not None:break
                            f.seek(pos)
                            time.sleep(.002)
                            continue
                        x=json.loads(line)
                        if x['kind']=='list' and root(x['image']) and root(x['meta']) and x['image'] not in hints:
                            hints.add(x['image'])
                            try:q.put_nowait((x['image'],x['t']))
                            except queue.Full:log(kind='overflow',cid=x['image'])
                        if x['kind']=='image_request':
                            for c in x['roots']:
                                if c in seen or not root(c):continue
                                seen.add(c)
                                log(kind='dispatch',cid=c,hinted=c in hints,t0=x['at'])
                                order=['merged','demand']
                                if len(seen)%2:order.reverse()
                                for name in order:users.submit(read,name,c,x['at'])
                        if x['kind']=='end':break
                if proc.wait():raise RuntimeError('browser')
        finally:
            for _ in range(4):q.put(None)
        users.shutdown()
        workers.shutdown()
        log(kind='end',hints=len(hints),requests=len(seen))
if __name__=='__main__':main()
