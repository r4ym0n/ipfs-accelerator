"""Single isolated paired trial. Launch only inside a new trial directory."""
import asyncio
import base64
import concurrent.futures as cf
import contextlib
import http.client
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time

import chain128 as chain
import httpsleg
import probe
from race import fetch
import service

lock = threading.Lock()
halt = threading.Event()
local = threading.local()
restricted = {401, 403, 429}


def log(**row):
    with lock:
        print(json.dumps(row), file=stream, flush=True)


def digest(cid):
    d = service.f.decode_cid(cid or '')
    return '1220' + d[2].hex() if d and d[1] == 18 and len(d[2]) == 32 else None


def meta_cid(x):
    if not x.get('verified') or not x.get('image'):
        return
    if x['kind'] == 'raw_token_ipfs':
        return probe.rawcid(x['mh'])
    if x['kind'] == 'pb_token_ipfs':
        raw = bytes([1, 112]) + bytes.fromhex(x['mh'])
        return 'b' + base64.b32encode(raw).decode().lower().rstrip('=')


def candidate(key, group, ts, gateway):
    if halt.is_set():
        return
    if not hasattr(local, 'client'):
        local.client = http.client.HTTPSConnection('gateway-v3.pinata.cloud', timeout=3)
    x = probe.test(local.client, key, group, ts)
    x['classified'] = time.time()
    meta = meta_cid(x)
    x['classification'] = x.pop('kind', None)
    if x.get('status') in restricted:
        halt.set()
    try:
        if meta and not halt.is_set():
            x['warm_start'] = time.time()
            end = time.time() + 7
            image, x['metadata_sha'], _, _ = fetch(gateway, meta, True, end)
            if image != x['image']:
                raise ValueError('image mismatch')
            x['meta_ready'] = time.time()
            _, x['logo_sha'], x['size'], _ = fetch(gateway, image, False, end)
            x['done'] = time.time()
    except Exception as exc:
        x['warm_error'] = type(exc).__name__
    log(kind='probe', **x)


def choose(keys, rng, policy):
    if not keys:
        return []
    if policy == 'weighted' and rng.random() < .4:
        if len(keys) < 20:
            return [(keys[0], 'small_first')]
        return [(keys[-1], 'large_last')]
    if len(keys) < 20:
        return [(rng.choice(keys), 'small')]
    return [(rng.choice(keys), 'uniform')]


def sample(gateway, policy, seed):
    rng = random.Random(seed)
    seen, pending = set(), set()
    tick = 0
    with open('ads.jsonl') as src, cf.ThreadPoolExecutor(3) as pool:
        while not halt.is_set():
            pos = src.tell()
            line = src.readline()
            if not line.endswith('\n'):
                src.seek(pos)
                time.sleep(.05)
                continue
            page = json.loads(line)
            if page['kind'] == 'end':
                if page['stopped']:
                    halt.set()
                break
            if page['kind'] != 'page' or time.time() - page['t'] > 5:
                continue
            for key, group in choose(page['mh'], rng, policy):
                finished = {f for f in pending if f.done()}
                for future in finished:
                    future.result()
                pending -= finished
                if key in seen or len(pending) >= 3:
                    continue
                if halt.wait(max(0, tick - time.monotonic())) or time.time() - page['t'] > 5:
                    continue
                seen.add(key)
                tick = time.monotonic() + .65
                pending.add(pool.submit(candidate, key, group, page['t'], gateway))
        for future in pending:
            future.result()


def get_stage(arm, gateways, event, cid, meta, io):
    end = event['t0'] + 10
    if io is None:
        return arm, fetch(gateways[arm], cid, meta, end)
    options = [arm, 'resident']
    if event['slot'] % 2:
        options.reverse()
    futures = {io.submit(fetch, gateways[k], cid, meta, end):k for k in options}
    try:
        for f in cf.as_completed(futures, timeout=max(0, end-time.time())):
            try:
                return futures[f], f.result()
            except Exception:
                continue
        raise ValueError('both failed')
    finally:
        for future in futures:
            future.cancel()


def user(arm, gateways, event, io):
    t = event['t0']
    if not event['meta'] and event.get('ref'):
        return httpsleg.read(arm, gateways, event, log)
    x = dict(kind='user', arm=arm, t0=t, token=event['token'], ok=False)
    try:
        if not event['meta']:
            x['error'] = 'unsupported'
            return
        cid = event['meta']
        for stage in ('metadata', 'logo'):
            x['step'] = stage
            x[stage + '_start'] = (time.time() - t) * 1000
            source, result = get_stage(arm, gateways, event, cid, stage == 'metadata', io)
            cid, sha, size, flight = result
            x[stage + '_source'] = source
            x.update(image=cid)
            x[stage + '_sha'] = sha
            x[stage + '_bytes'] = size
            x[stage + '_flight'] = flight
            x[stage + '_end'] = (time.time() - t) * 1000
        x['ok'] = x['logo_end'] <= 10000
    except Exception as exc:
        x['error'] = type(exc).__name__
    finally:
        log(**x)


async def observe(sec, watcher, sampler):
    task = asyncio.create_task(chain.run(sec, 'api.mainnet.solana.com', include_http=True))
    try:
        while not task.done():
            if (halt.is_set() or Path('../STOP').exists() or shutil.disk_usage('.').free < 10*2**30
                    or watcher.poll() is not None or sampler.done()):
                raise RuntimeError('halt')
            await asyncio.sleep(1)
        await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@contextlib.contextmanager
def ephemeral_blocks(parent):
    work = parent / 'demand'
    work.mkdir(parents=True, exist_ok=True)
    link = work / 'native-b-blocks'
    with tempfile.TemporaryDirectory(prefix='blocks-', dir=work) as tmp:
        link.symlink_to(Path(tmp).name, target_is_directory=True)
        try:
            yield
        finally:
            if link.is_symlink() and os.readlink(link) == Path(tmp).name:
                link.unlink()


def main(sec, seed, mode='pure'):
    global stream
    os.umask(0o077)
    policy = 'weighted' if seed % 2 else 'uniform'
    if mode not in ('pure','blended'):
        raise ValueError(mode)
    service.BIN = Path('/opt/lab119/pool')
    gateways = {}
    arms = ['base', 'pool']
    seen = set()
    with contextlib.ExitStack() as stack:
        stream = stack.enter_context(open('events.jsonl', 'x'))
        io = dict.fromkeys(arms)
        if mode == 'blended':
            ready = json.loads(Path('/var/lib/ipfs-preheat70/ready.json').read_text())
            host, port = ready['gateway'].split(':')
            if host != '127.0.0.1' or not port.isdigit():
                raise ValueError('non-loopback')
            gateways['resident'] = 'http://' + ready['gateway']
            io = {a: stack.enter_context(cf.ThreadPoolExecutor(16)) for a in arms}
        for arm in (arms if seed % 4 < 2 else arms[::-1]):
            parent = Path(arm).resolve()
            stack.enter_context(ephemeral_blocks(parent))
            info, *_ = stack.enter_context(service.node(parent))
            gateways[arm] = 'http://' + info['gateway']
            log(kind='node', arm=arm, peers=info['peers'], policy=policy, mode=mode)
        pools = {a: stack.enter_context(cf.ThreadPoolExecutor(8, thread_name_prefix=a)) for a in arms}
        def emit(**r):
            if 'token' not in r:
                return log(kind='subscription', **r)
            if r['token'] in seen:
                return
            seen.add(r['token'])
            log(kind='chain', mh=digest(r['meta']), **{k: r[k] for k in ('token','slot','meta','t0','uri_kind')})
            for a in (arms if len(seen) % 2 else arms[::-1]):
                pools[a].submit(user, a, gateways, r, io[a])
        chain.emit = emit
        ads = stack.enter_context(open('ads.jsonl', 'x'))
        watcher = subprocess.Popen([sys.executable, '-B', '/opt/lab128/watch.py', str(sec+65)], stdout=ads)
        stack.callback(service.stop, watcher)
        workers = stack.enter_context(cf.ThreadPoolExecutor(1))
        sampler = workers.submit(sample, gateways['pool'], policy, seed)
        try:
            if not halt.wait(35):
                asyncio.run(observe(sec, watcher, sampler))
        finally:
            halt.set()
            sampler.result(timeout=20)
        log(kind='finished', count=len(seen))


if __name__ == '__main__':
    main(int(sys.argv[1]), int(sys.argv[2]), *sys.argv[3:])

