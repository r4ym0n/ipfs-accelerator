"""Same live PumpDev events, two independent Kubo sessions, one fetchd processor per arm."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

from channels import process
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/'services/fetchd/src'))
import fetchd

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('seconds', type=int)
    parser.add_argument('--swap', action='store_true')
    opts = parser.parse_args()
    os.umask(0o077)
    os.environ['RELAY_LAB_NATIVE']='1'
    (ROOT/'runs').mkdir(exist_ok=True)
    run = Path(tempfile.mkdtemp(dir=ROOT/'runs', prefix='paired-'))
    print(run,flush=True)
    with ExitStack() as stack:
        out=stack.enter_context(open(run/'results.jsonl','x'))
        lock=threading.Lock()
        def log(**r):
            with lock:
                print(json.dumps(r),file=out,flush=True)
        arms=nodes(stack,run,log,('merged','base') if opts.swap else ('base','merged'))
        def handle(arm,cand):
            args,store,node,guard=arms[arm]
            proc=fetchd.Processor(args,store)
            result=dict(kind='item',arm=arm,token=cand.token,ok=False)
            try:
                proc.process(cand)
                row=store.token_get(cand.chain,cand.token)
                result.update(status=row['status'],ready_ms=row['ready_ms'],meta=row['meta_cid'],
                              cid=row['cid'],meta_via=proc.t.get('meta_via'),via=proc.t.get('image_via'))
                if row['status']=='ok' and row['cid'] and row['meta_cid']:
                    for k in ('meta','cid'):
                        with guard:
                            node.stdin.write((json.dumps(dict(Op='audit',CID=result[k]))+'\n').encode())
                            node.stdin.flush()
                            answer=json.loads(node.stdout.readline())
                        result[k+'_digest']=answer['sha']
                    result['ok']=True
            except Exception as exc:
                result['error']=type(exc).__name__
            log(**result)
        seen=set()
        with ThreadPoolExecutor(12) as pool, subprocess.Popen([sys.executable,ROOT/'research/experiments/platform_ws.py',
                str(opts.seconds),'--events'],stdout=subprocess.PIPE) as source:
            futures=[]
            for line in source.stdout:
                x=json.loads(line)
                if x['token'] in seen:continue
                seen.add(x['token'])
                cand=fetchd.Candidate('PumpDev','solana',x['token'],x['token'],'',metadata_ref=x['meta'],
                                       seen_ms=int(1000*x['t0']))
                log(kind='event',token=x['token'],meta=x['meta'],t0=x['t0'])
                for arm in arms:futures.append(pool.submit(handle,arm,cand))
            if source.wait()!=0:raise RuntimeError("feed failed")
            for f in futures:f.result()
        log(kind='end',n=len(seen),counters={k:v[1].snapshot()['counters'] for k,v in arms.items()})

def nodes(stack,run,log,order,binary='checknode',trace51=False,wide65=None,adaptive68=False,admit69=False):
    arms={}
    for arm in order:
        compare=arm=='base' and os.getenv('LAB_HINT')=='1'
        d=run/('demand' if compare else arm)
        d.mkdir()
        os.chdir(d)
        node=stack.enter_context(process('disk-b',arm,executable=str(ROOT/'bin'/binary)))
        ready=json.loads(node.stdout.readline())
        log(kind='node',arm=arm,**{k:ready[k] for k in ('peers','gateway')})
        api='unix://'+str(d/'lab-put.sock')
        fetchd.wait_ipfs(api,timeout=6)
        sock=''
        legacy=arm=='base' and not compare and os.getenv('LAB_P0')=='1'
        if arm in ('merged','demand') or legacy or compare:
            sock=str(d/('legacy.sock' if legacy else 'acc.sock'))
            child=stack.enter_context(subprocess.Popen([ROOT/'bin'/('pre-p0' if legacy else 'acceleratord-admission69' if admit69 else 'acceleratord-mixed68' if adaptive68 else 'acceleratord-window65' if arm==wide65 else 'acceleratord-trace51' if trace51 else 'acceleratord'),'-socket',sock,'-kubo',api]))
            stack.callback(child.terminate)
            for _ in range(80):
                if Path(sock).is_socket():break
                time.sleep(.05)
            if not Path(sock).is_socket():raise RuntimeError("accelerator failed to start")
        args=SimpleNamespace(ipfs_api=api,ipfs_gateway='http://'+ready['gateway'],
            accelerator_socket=sock,ipfs_fallback_gateways=fetchd.DEFAULT_FALLBACK_GATEWAYS.split(','),
            race_timeout=8,meta_timeout=5,pin_wait=8,pin_rescue_wait=2,fetch_timeout=8)
        arms[arm]=(args,fetchd.Store(str(d/'store.sqlite')),node,threading.Lock())
    os.chdir(run)
    return arms

if __name__=='__main__':
    main()
