"""Run one isolated multi-Kubo race against a single-node control.

Input CIDs are explicit test samples. Each CID is fetched once per arm; cache hits are
not benchmark evidence. All nodes and proxies are loopback-only and use fresh repos.
"""
import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
BIN = ROOT / 'runs/r194/bin'
SAMPLES = [
    'Qmd4Dmac6NnZdAWkCp3VUnHuQsrWKHppLCoZ9NedaijjA3',
    'QmQyU5dcgm8QYpgxY2jvVdwoqBaEjhfLjDUqSftP2f6Dty',
    'bafkreiawsjnnmtpqeclywomccuatdia6w57csfkqa55oo5cmqu4qtcflqy',
    'QmcE6GZJcsUHJeox5qheWhDQ7vS441p9YNn2TyHto1CX9d',
    'QmbUhjxhj46TE73eXDvCswTfPrPDbQrtevXaauRg6LTZLh',
]
PEERS = ','.join([
    '/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4',
    '/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ',
    '/dns4/bitswap.filebase.io/tcp/443/wss/p2p/12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH',
])
DIRECT_PEERS = ','.join(PEERS.split(',')[:2])


def exit_on_sigterm(signum, _frame):
    raise SystemExit(128 + signum)


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def get_json(url, timeout=3):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read(1 << 20))


def fetch_blob(port, c, timeout):
    start = time.monotonic()
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{port}/v1/blob/{c}', timeout=timeout) as r:
            body = r.read()
            return {
                'ok': r.status == 200, 'status': r.status, 'ms': round((time.monotonic() - start) * 1000, 3),
                'bytes': len(body), 'sha256': hashlib.sha256(body).hexdigest(),
                'winner': r.headers.get('X-Winner-Lane') or '', 'cache': r.headers.get('X-Cache') or '',
            }
    except urllib.error.HTTPError as e:
        detail = e.read(160).decode('utf-8', 'replace').strip()
        return {'ok': False, 'status': e.code, 'ms': round((time.monotonic() - start) * 1000, 3), 'error': detail}
    except Exception as e:
        return {'ok': False, 'ms': round((time.monotonic() - start) * 1000, 3), 'error': type(e).__name__}


def main():
    signal.signal(signal.SIGTERM, exit_on_sigterm)
    p = argparse.ArgumentParser()
    p.add_argument('cids', nargs='*', default=[])
    p.add_argument('--cid-file')
    p.add_argument('--warmup', type=float, default=20)
    p.add_argument('--timeout', type=float, default=8)
    args = p.parse_args()
    cids = list(args.cids)
    if args.cid_file:
        cids.extend(x.strip() for x in Path(args.cid_file).read_text().splitlines() if x.strip() and not x.startswith('#'))
    if not cids:
        cids = SAMPLES
    if len(set(cids)) != len(cids):
        raise SystemExit('duplicate CID would measure cache hits')

    out = Path(tempfile.mkdtemp(prefix='live-', dir=ROOT / 'runs/r194'))
    print(out, flush=True)
    procs = []
    logs = []
    def start(name, cmd, env_extra=None):
        log = (out / f'{name}.log').open('wb')
        env = os.environ.copy()
        env.update(GOMEMLIMIT='350MiB', GOMAXPROCS='2')
        env.update(env_extra or {})
        p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, env=env, start_new_session=True)
        logs.append(log)
        procs.append((name, p))
        return p

    def stop_all():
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

    nodes = {}
    proxies = {}
    try:
        variants = [('control', 'default'), ('default', 'default'), ('dht', 'dht'), ('wide', 'wide'), ('direct', 'direct')]
        for name, variant in variants:
            port = free_port()
            repo = out / f'node-{name}'
            peers = DIRECT_PEERS if name == 'direct' else PEERS
            cmd = [str(BIN / 'labkubo'), '-gateway', f'127.0.0.1:{port}', '-repo', str(repo), '-variant', variant]
            if name in ('wide', 'direct'):
                cmd += ['-peers', peers]
            start('node-' + name, cmd)
            nodes[name] = port

        deadline = time.time() + 15
        for name, port in nodes.items():
            while True:
                try:
                    get_json(f'http://127.0.0.1:{port}/lab/health', timeout=1)
                    break
                except Exception:
                    if time.time() > deadline:
                        raise RuntimeError(f'{name} did not become ready')
                    time.sleep(.1)

        for name, lane_spec in [
            ('control', f'control=http://127.0.0.1:{nodes["control"]}'),
            ('race', ','.join(f'{n}=http://127.0.0.1:{nodes[n]}' for n in ('default', 'dht', 'wide', 'direct'))),
        ]:
            port = free_port()
            (out / f'cache-{name}').mkdir()
            cmd = [str(BIN / 'raceproxy'), '-listen', f'127.0.0.1:{port}', '-lanes', lane_spec,
                   '-cache', str(out / f'cache-{name}'), '-timeout', f'{args.timeout}s',
                   '-event-log', str(out / f'{name}-events.jsonl')]
            start('proxy-' + name, cmd)
            proxies[name] = port
        time.sleep(.4)
        health0 = {n: get_json(f'http://127.0.0.1:{p}/lab/health') for n, p in nodes.items()}
        (out / 'health-start.json').write_text(json.dumps(health0, indent=2))
        if args.warmup:
            time.sleep(args.warmup)

        stream = (out / 'events.jsonl').open('x')
        try:
            for i, c in enumerate(cids):
                order = ('control', 'race') if i % 2 == 0 else ('race', 'control')
                with cf.ThreadPoolExecutor(2) as pool:
                    jobs = {arm: pool.submit(fetch_blob, proxies[arm], c, args.timeout + 5) for arm in order}
                    row = {'cid': c, 'order': order}
                    for arm in order:
                        row[arm] = jobs[arm].result()
                row['sha256_match'] = row['control'].get('sha256') == row['race'].get('sha256') if row['control'].get('ok') and row['race'].get('ok') else None
                print(json.dumps(row), file=stream, flush=True)
        finally:
            stream.close()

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
            'nodes': {n: get_json(f'http://127.0.0.1:{p}/lab/health') for n, p in nodes.items()},
            'proxy_stats': {n: get_json(f'http://127.0.0.1:{p}/v1/stats') for n, p in proxies.items()},
            'resources': resources,
        }
        (out / 'summary.json').write_text(json.dumps(summary, indent=2))
        print(json.dumps(summary))
    finally:
        stop_all()


if __name__ == '__main__':
    os.umask(0o077)
    main()
