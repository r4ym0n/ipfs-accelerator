"""Paired live PumpPortal metadata→image benchmark for multi-Kubo race.

One processed Solana subscription feeds independent fresh events to two arms at the
same time. The control arm is raceproxy with one default Kubo; the race arm is the
same proxy logic across default, accelerated DHT, wide peering and directed peering.
"""
import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import asyncio
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'services/fetchd/src'))
sys.path.extend(str(ROOT / 'deploy' / p) for p in ('r70', 'r128'))
sys.path.insert(0, str(Path(__file__).parent))
import chain128
import live

BIN = ROOT / 'runs/r194/bin'
CID_RE = re.compile(r'^(?:ipfs://|https?://[^/]+/ipfs/)(Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{20,180})(?:[?#].*)?$')


def image_root(payload):
    try:
        ref = json.loads(payload).get('image')
    except Exception:
        return ''
    if not isinstance(ref, str):
        return ''
    m = CID_RE.match(ref.strip())
    return m.group(1) if m else ''


def exit_on_sigterm(signum, _frame):
    raise SystemExit(128 + signum)


def start_process(out, procs, logs, name, cmd):
    log = (out / f'{name}.log').open('wb')
    env = os.environ.copy()
    env.update(GOMEMLIMIT='350MiB', GOMAXPROCS='2')
    p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, env=env, start_new_session=True)
    logs.append(log)
    procs.append((name, p))


def stop_all(procs, logs):
    for name, p in reversed(procs):
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
    deadline = time.time() + 8
    for name, p in reversed(procs):
        while p.poll() is None and time.time() < deadline:
            time.sleep(.05)
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    for log in logs:
        log.close()


def fetch_bytes(port, c, timeout):
    import urllib.error
    import urllib.request
    start = time.monotonic()
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{port}/v1/blob/{c}', timeout=timeout) as r:
            body = r.read()
            return {'ok': r.status == 200, 'status': r.status, 'ms': round((time.monotonic() - start) * 1000, 3),
                    'bytes': len(body), 'sha256': hashlib.sha256(body).hexdigest(),
                    'winner': r.headers.get('X-Winner-Lane') or '', 'cache': r.headers.get('X-Cache') or '',
                    'body': body}
    except urllib.error.HTTPError as e:
        return {'ok': False, 'status': e.code, 'ms': round((time.monotonic() - start) * 1000, 3),
                'error': e.read(160).decode('utf-8', 'replace').strip()}
    except Exception as e:
        return {'ok': False, 'ms': round((time.monotonic() - start) * 1000, 3), 'error': type(e).__name__}


def arm_read_full(arm, port, event, timeout):
    t0 = event['t0']
    started = time.time()
    deadline = t0 + timeout
    row = {'kind': 'result', 'arm': arm, 'token': event['token'], 't0': t0,
           'dispatch_ms': round((started - t0) * 1000, 3)}
    try:
        meta = fetch_bytes(port, event['meta'], max(.1, deadline - time.time()) + 2)
        body = meta.pop('body', b'')
        row['meta'] = meta
        if not meta.get('ok'):
            row['error'] = 'metadata'
            return row
        row['meta_ms'] = round((time.time() - t0) * 1000, 3)
        image = image_root(body)
        row['image'] = image
        if not image:
            row['error'] = 'unsupported_image'
            return row
        img = fetch_bytes(port, image, max(.1, deadline - time.time()) + 2)
        img.pop('body', None)
        row['image_result'] = img
        if not img.get('ok'):
            row['error'] = 'image'
            return row
        total = (time.time() - t0) * 1000
        row['total_ms'] = round(total, 3)
        if total <= timeout * 1000:
            row['ok'] = True
        else:
            row['error'] = 'deadline'
        return row
    except Exception as exc:
        row['error'] = type(exc).__name__
        return row


def main():
    signal.signal(signal.SIGTERM, exit_on_sigterm)
    p = argparse.ArgumentParser()
    p.add_argument('--seconds', type=float, default=120)
    p.add_argument('--warmup', type=float, default=30)
    p.add_argument('--timeout', type=float, default=10)
    p.add_argument('--host', default='api.mainnet.solana.com')
    args = p.parse_args()

    out = Path(tempfile.mkdtemp(prefix='feed-', dir=ROOT / 'runs/r194'))
    print(out, flush=True)
    procs, logs = [], []
    nodes, proxies = {}, {}
    try:
        variants = [('control', 'default'), ('default', 'default'), ('dht', 'dht'), ('wide', 'wide'), ('direct', 'direct')]
        for name, variant in variants:
            port = live.free_port()
            cmd = [str(BIN / 'labkubo'), '-gateway', f'127.0.0.1:{port}', '-repo', str(out / f'node-{name}'), '-variant', variant]
            if name in ('wide', 'direct'):
                cmd += ['-peers', live.DIRECT_PEERS if name == 'direct' else live.PEERS]
            start_process(out, procs, logs, 'node-' + name, cmd)
            nodes[name] = port
        deadline = time.time() + 15
        for name, port in nodes.items():
            while True:
                try:
                    live.get_json(f'http://127.0.0.1:{port}/lab/health', timeout=1)
                    break
                except Exception:
                    if time.time() > deadline:
                        raise RuntimeError(f'{name} did not become ready')
                    time.sleep(.1)
        lane_specs = [
            ('control', f'control=http://127.0.0.1:{nodes["control"]}'),
            ('race', ','.join(f'{n}=http://127.0.0.1:{nodes[n]}' for n in ('default', 'dht', 'wide', 'direct'))),
        ]
        for name, lane_spec in lane_specs:
            port = live.free_port()
            (out / f'cache-{name}').mkdir()
            cmd = [str(BIN / 'raceproxy'), '-listen', f'127.0.0.1:{port}', '-lanes', lane_spec,
                   '-cache', str(out / f'cache-{name}'), '-timeout', f'{args.timeout}s',
                   '-event-log', str(out / f'{name}-objects.jsonl')]
            start_process(out, procs, logs, 'proxy-' + name, cmd)
            proxies[name] = port
        time.sleep(.4)
        (out / 'health-start.json').write_text(json.dumps({n: live.get_json(f'http://127.0.0.1:{p}/lab/health') for n, p in nodes.items()}, indent=2))
        if args.warmup:
            time.sleep(args.warmup)

        stream = (out / 'events.jsonl').open('x')
        lock = threading.Lock()
        seen = set()
        executors = {'control': cf.ThreadPoolExecutor(16), 'race': cf.ThreadPoolExecutor(16)}

        def log(**row):
            with lock:
                print(json.dumps(row), file=stream, flush=True)

        def emit(**event):
            if 'token' not in event:
                log(kind='subscription', **event)
                return
            token = event['token']
            if token in seen:
                return
            seen.add(token)
            log(kind='event', **event)
            if event.get('meta'):
                for arm in ('control', 'race'):
                    executors[arm].submit(lambda a=arm, e=dict(event): log(**arm_read_full(a, proxies[a], e, args.timeout)))

        chain128.emit = emit
        try:
            end = time.monotonic() + args.seconds
            while time.monotonic() < end:
                try:
                    asyncio.run(chain128.run(end - time.monotonic(), args.host))
                except Exception as exc:
                    if time.monotonic() >= end:
                        break
                    log(kind='subscription', error=type(exc).__name__, reconnect_s=3)
                    time.sleep(3)
        finally:
            for pool in executors.values():
                pool.shutdown(wait=True)
            stream.close()
        if not seen:
            raise RuntimeError('empty window')

        resources = {}
        for name, proc in procs:
            if not name.startswith('node-') or proc.poll() is not None:
                continue
            try:
                status = Path(f'/proc/{proc.pid}/status').read_text()
                rss = next((int(x.split()[1]) for x in status.splitlines() if x.startswith('VmRSS:')), 0)
                threads = next((int(x.split()[1]) for x in status.splitlines() if x.startswith('Threads:')), 0)
                resources[name[5:]] = {'rss_kib': rss, 'threads': threads}
            except Exception:
                pass
        summary = {
            'nodes': {n: live.get_json(f'http://127.0.0.1:{p}/lab/health') for n, p in nodes.items()},
            'proxy_stats': {n: live.get_json(f'http://127.0.0.1:{p}/v1/stats') for n, p in proxies.items()},
            'resources': resources,
        }
        (out / 'summary.json').write_text(json.dumps(summary, indent=2))
        print(json.dumps(summary))
    finally:
        stop_all(procs, logs)


if __name__ == '__main__':
    os.umask(0o077)
    main()
