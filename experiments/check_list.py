"""Verify paired metadata and image hints from observed public lists on a fresh test node."""
import concurrent.futures as cf,contextlib,json,os,sys,tempfile,threading,time
from pathlib import Path
from live_compare import nodes,ROOT,fetchd
from ws_user import root,user

def main(path,limit):
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1')
    pairs={}
    for x in map(json.loads,open(path)):
        if x['kind']=='list' and root(x['image']) and root(x['meta']) and x['image']!=x['meta']:
            pairs.setdefault(x['meta'],x['image'])
    run=Path(tempfile.mkdtemp(dir=ROOT/'runs',prefix='list-check-'))
    print(run,len(pairs),flush=True)
    if not pairs:return
    with contextlib.ExitStack() as stack:
        out=stack.enter_context(open(run/'events.jsonl','x'))
        lock=threading.Lock()
        def log(**r):
            with lock:print(json.dumps(r),file=out,flush=True)
        args=nodes(stack,run,log,['demand'])['demand'][0]
        def verify(item):
            meta,image=item
            def record(**x):
                x.update(hint=image,match=bool(x.get('image') and fetchd.same_cid(x['image'],image)))
                log(**x)
            user('list',args.ipfs_gateway,dict(token=meta,t0=time.time(),meta=meta),record)
        with cf.ThreadPoolExecutor(4) as pool:
            list(pool.map(verify,list(pairs.items())[:limit]))
        log(kind='end',source=Path(path).name,n=min(limit,len(pairs)))
if __name__=='__main__':main(sys.argv[1],int(sys.argv[2]))
