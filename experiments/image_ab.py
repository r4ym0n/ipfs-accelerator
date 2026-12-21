"""Historical public references on fresh equal nodes. No simulated lead."""
from live_compare import ROOT, nodes,fetchd
import contextlib, concurrent.futures as cf, json,os,sys,tempfile,random,threading,time,collections
from pathlib import Path
from ws_user import user,root
def samples():
    rows=list(map(json.loads,(ROOT/'runs/projected-r44/public.jsonl').open()))
    statuses=collections.defaultdict(set)
    hints=set()
    for r in rows:
        if r['kind']=='picture':statuses[r['c']].add(r['status'])
        if r['kind']=='public_fields' and len(set(r['c']))==1:hints.add(r['c'][0])
    groups=collections.defaultdict(list)
    for r in rows:
        if r['kind']=='pump.fun' and r['c'] in hints:label='pump'
        elif r['kind']=='raydium.io' and r['c'] in statuses:label='ray_ok' if 200 in statuses[r['c']] else 'ray_404'
        else:continue
        assert root(r['meta']) and root(r['c'])
        groups[label].append((label,r))
    return groups
def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    groups=samples()
    jobs=[j for g in groups.values() for j in g]
    assert len(jobs)==len(set(r['c'] for _,r in jobs))
    random.Random(44).shuffle(jobs)
    rev='--reverse' in sys.argv
    d=Path(tempfile.mkdtemp(prefix='image-ab-',dir=ROOT/'runs'))
    print(d,flush=True)
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        lock=threading.Lock()
        def log(**v):
            with lock:print(json.dumps(dict(at=time.time(),**v)),file=f,flush=True)
        log(kind='start',reverse=rev,n=len(jobs))
        order=['base','merged']
        if rev:order.reverse()
        arms=nodes(stack,d,log,order)
        time.sleep(5)
        def trial(j,group,r):
            warm='merged' if (j%2==0)^rev else 'base'
            cfg=arms[warm][0]
            def hint():
                start=time.time()
                try:
                    fetchd.direct_warm(cfg.accelerator_socket,cfg.ipfs_api,r['c'],fetchd.MAX_IMAGE_BYTES,6.5)
                    err=''
                except Exception as exc:err=type(exc).__name__
                log(kind='hint',token=r['m'],delay=(start-t0)*1000,err=err,elapsed=(time.time()-start)*1000)
            with cf.ThreadPoolExecutor(3) as pool:
                t0=time.time()
                ev=dict(token=r['m'],meta=r['meta'],t0=t0)
                log(kind='pair',group=group,warm=warm,expected=r['c'],**ev)
                futures=[pool.submit(hint)]
                for k in order:
                    futures.append(pool.submit(user,k,arms[k][0].ipfs_gateway,ev,log))
                for future in futures:future.result()
        with cf.ThreadPoolExecutor(2) as pool:
            pending=[]
            for j,(group,r) in enumerate(jobs):
                pending.append(pool.submit(trial,j,group,r))
            for fut in pending:fut.result()
        log(kind='end',n=len(jobs))
if __name__=='__main__':main()
