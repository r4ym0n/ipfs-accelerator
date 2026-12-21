"""Prospective paired Kubo HTTP trial. No host ports or persistent repositories."""
import base64
import concurrent.futures as cf
import contextlib
import hashlib
import itertools
import json
import os
import subprocess
import sys
from realtime import docker
import threading
import time

from channels import passive, process, send
from dagrelay import binary, check, parse, peer
from platform_race import collect, flap, log, stage
from split_loop import reason


MODE = 'car' if '--direct' in sys.argv else ('put' if '--put' in sys.argv else 'import')


if '--external' in sys.argv:
    MODE = 'external'


@contextlib.contextmanager
def sidecar(name):
    cmd = ['.lab-kubo/sidecar','native'] if '--native' in sys.argv else docker+['exec','-i',name,'/sidecar']
    with subprocess.Popen(cmd,stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as proc:
        try:
            yield proc
        finally:
            proc.stdin.close()
            check(proc.wait(timeout=10)==0,'sidecar exit')


class Node:
    def __init__(self, stack, index):
        name = 'memelab-ab-'+str(index)
        if index=='writer':
            self.proc = stack.enter_context(sidecar('memelab-ab-1'))
        else:
            disk = MODE=='external'
            role = ('disk-b' if index else 'disk-a') if disk else 'ab'
            self.proc = stack.enter_context(process(role,name,
                executable='.lab-kubo/disknode' if disk else '.lab-kubo/abnode',
                sidecar='.lab-kubo/sidecar' if disk and index else None))
            ready = json.loads(self.proc.stdout.readline())
            log('node', index=index, mode=MODE, peers=ready['peers'],gateway=ready.get('gateway'))
            check(ready['peers'] > 0, 'bootstrap')
        self.pending = {}
        self.ids = itertools.count()
        self.lock = threading.Lock()
        threading.Thread(target=self.receive, daemon=True).start()

    def receive(self):
        for line in self.proc.stdout:
            row = json.loads(line)
            self.pending.pop(row['id']).set_result(row)

    def request(self, op, cid, at=0, car=b''):
        future = cf.Future()
        key = str(next(self.ids))
        buf = json.dumps(dict(ID=key, Op=op, CID=cid, At=at,
                              Car=base64.b64encode(car).decode())).encode()+b'\n'
        with self.lock:
            self.pending[key] = future
            send(self.proc, buf)
        return future


def trial(x, paths, pools, nodes, seen, lock):
    r = {k:x[k] for k in ('tx','token','launchpad','source','t0','meta')}
    def fetch(i, c):
        ways = dict(paths[i])
        if x['launchpad']=='Flap' and binary(c)[:2]==b'\x01\x55':
            ways['flap'] = flap
        return stage(x, ('meta','image')[i], c, ways, pools[i])

    try:
        r['status'] = 'meta_failed'
        r['meta_source'], data = fetch(0, x['meta'])
        if not data:
            return
        r['status'] = 'unsupported'
        c, path = parse(json.loads(data[0]).get('image') or '')
        if not c or path:
            return
        key = binary(c)[-34:]
        r['cid'] = c
        with lock:
            if key in seen:
                r['status'] = 'duplicate'
                return
            seen.add(key)
        # Independent bits choose the physical receiver and the common delay.
        slot = hashlib.sha256(key).digest()[0]
        b = 1 if MODE=='external' else slot & 1
        delay = 1000 if slot & 2 else 50
        known = time.time_ns()//1000000
        r.update(known=known, delay=delay, receiver=b, status='scheduled')
        requests = {k:nodes[i].request('get', c, known+delay)
                    for k,i in [('plain',1-b),('side',b)]}
        try:
            r['route'], data = fetch(1,c)
            if data:
                raw, car, count = data
                r.update(digest=hashlib.sha256(raw).hexdigest(), blocks=count,
                         car_bytes=len(car))
                tx_start = time.monotonic()
                target = nodes[2] if MODE=='external' else nodes[b]
                r['imported'] = target.request(MODE,c,car=car).result(12)
                r['handoff_ms'] = (time.monotonic()-tx_start)*1000
        except Exception as e:
            r['push_error'] = reason(e)
        for k, f in requests.items():
            r[k] = f.result(14)
        r['status'] = 'pair'
        if MODE != 'car':
            audit = nodes[b].request('audit',c)
            r['offline'] = audit.result(12)
            warm = [node.request('get',c) for node in nodes[:2]]
            r['warm_plain'] = warm[1-b].result(12)
            r['warm_side'] = warm[b].result(12)
    except Exception as e:
        r['error'] = reason(e)
    finally:
        log('trial', **r)


def run(duration):
    with contextlib.ExitStack() as stack:
        enter = stack.enter_context
        nodes = [Node(stack,i) for i in range(2)]
        if MODE=='external':
            nodes.append(Node(stack,'writer'))
        dht, n = enter(passive('memelab-ab-dht'))
        paths = [dict(dht=dht, **{k:enter(peer(k,'.lab-kubo/platform'))
                                  for k in ['pinata','dhtpeer']}) for _ in range(2)]
        pools = [enter(cf.ThreadPoolExecutor(n)) for n in (12,16)]
        workers = enter(cf.ThreadPoolExecutor(16))
        seen, lock = set(), threading.Lock()
        status = collect(stack,duration,n,lambda x:workers.submit(
            trial,x,paths,pools,nodes,seen,lock))
    log('end')
    if status:
        raise RuntimeError('PumpDev subscription failed')


if __name__=='__main__':
    if '--native' in sys.argv:
        check(MODE=='external','native requires --external')
        os.umask(0o077)
        os.environ['RELAY_LAB_NATIVE']='1'
        open('gateway-events.jsonl','a').close()
    run(int(sys.argv[1]))
