#!/usr/bin/env python3
"""Replay production-shaped confirmed metadata→image tasks against the isolated R258 lab."""
import argparse, concurrent.futures as cf, importlib.util, json, os, time
from pathlib import Path

def load_bench(root):
    spec=importlib.util.spec_from_file_location('bench258',root/'research/rounds/r258/bench.py')
    bench=importlib.util.module_from_spec(spec);spec.loader.exec_module(bench)
    return bench

def post_task(bench,sock,cid,kind,timeout=8):
    body=json.dumps({'cid':cid,'kind':kind,'source':'bsc','priority':'confirmed'}).encode()
    conn=bench.UnixHTTPConnection(str(sock),timeout)
    t=time.monotonic();out={'cid':cid,'kind':kind}
    try:
        conn.request('POST','/v1/tasks',body,{'Content-Type':'application/json'})
        res=conn.getresponse();data=res.read(8192)
        out['status']=res.status
        try:out.update(json.loads(data))
        except Exception:out['error']=data.decode(errors='replace')[:100]
    except Exception as e:out['error']=type(e).__name__
    finally:conn.close()
    out['ms']=round((time.monotonic()-t)*1000,2)
    return out

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--root',type=Path,default=Path(__file__).parents[3])
    ap.add_argument('--objects',type=Path,required=True)
    ap.add_argument('--out',type=Path,required=True)
    ap.add_argument('--binary',type=Path,help='engine binary for this run; default is bin/acceleratord')
    ap.add_argument('--workers',type=int,default=4)
    args=ap.parse_args()
    root=args.root.resolve();bench=load_bench(root)
    os.environ["LAB_IMAGE_PREFETCH_MB"]="8"
    objects=[json.loads(x) for x in open(args.objects)]
    args.out.mkdir(parents=True,exist_ok=True)
    with bench.Lab(root,args.out/'lab',binary=args.binary) as lab:
        before=lab.snapshot()
        sock=lab.socket
        def one(obj,start):
            while time.monotonic()<start:time.sleep(.0005)
            meta=post_task(bench,sock,obj['metadata_cid'],'metadata')
            image=post_task(bench,sock,obj['image_cid'],'image')
            return {'object_index':obj['object_index'],'meta':meta,'image':image,'ms':round((time.monotonic()-start)*1000,2)}
        start=time.monotonic()+0.1
        with cf.ThreadPoolExecutor(args.workers) as pool:
            rows=list(pool.map(lambda obj:one(obj,start),objects))
        (args.out/'rows.jsonl').write_text(''.join(json.dumps(r,sort_keys=True)+'\n' for r in rows))
        quiet=lab.wait_quiet(timeout=3)
        after=lab.snapshot()
        (args.out/'quiet.json').write_text(json.dumps(quiet,indent=2,sort_keys=True))
        (args.out/'metrics.txt').write_text(lab.metric_text())
        (args.out/'cost.json').write_text(json.dumps(bench.cost_delta(before,after,lab.log_chunk(before,after)),indent=2,sort_keys=True))
        print(json.dumps({
            'rows':len(rows),
            'meta_status':{str(x):sum(r['meta'].get('status')==x for r in rows) for x in sorted({r['meta'].get('status') for r in rows})},
            'image_status':{str(x):sum(r['image'].get('status')==x for r in rows) for x in sorted({r['image'].get('status') for r in rows})},
            'meta_states':{str(x):sum(r['meta'].get('state')==x for r in rows) for x in sorted({r['meta'].get('state','?') for r in rows})},
            'image_states':{str(x):sum(r['image'].get('state')==x for r in rows) for x in sorted({r['image'].get('state','?') for r in rows})},
        },sort_keys=True))

if __name__=='__main__':main()
