#!/usr/bin/env python3
"""Isolated restart-local benchmark for R286.

Each arm warms a 4MiB legacy CIDv0 image once through the throttled loopback
upstream, restarts the accelerator against the same Kubo repository, then
measures the repeated task. Restarting removes the copycat memory cache while
retaining verified blocks in Kubo, so the comparison isolates the offline local
repository lane.
"""
import argparse
import importlib.util
import json
import os
import pathlib
import statistics
import subprocess
import tempfile
import time

spec = importlib.util.spec_from_file_location('bench', pathlib.Path(__file__).resolve().parents[1] / 'r265' / 'bench_readd.py')
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
stream_spec = importlib.util.spec_from_file_location('stream', pathlib.Path(__file__).resolve().parents[1] / 'r269' / 'bench_stream_readd.py')
mod = importlib.util.module_from_spec(stream_spec)
stream_spec.loader.exec_module(mod)
ROOT = pathlib.Path(__file__).resolve().parents[3]


def start_kubo(work):
    kubo_dir = pathlib.Path(work) / 'kubo'
    kubo_dir.mkdir(parents=True)
    log = open(pathlib.Path(work) / 'kubo.log', 'ab')
    env = os.environ.copy()
    env['LAB_PREHEAT_RPC'] = '1'
    rpc_port = m.free_port()
    gateway_port = m.free_port()
    env['LAB_RPC_LISTEN'] = f'127.0.0.1:{rpc_port}'
    env['LAB_GATEWAY_LISTEN'] = f'127.0.0.1:{gateway_port}'
    proc = subprocess.Popen([str(ROOT / 'bin/ab-kubo')], cwd=kubo_dir, stdout=log, stderr=subprocess.STDOUT, env=env)
    m.wait_kubo(rpc_port, kubo_dir / 'peer-id', proc)
    return proc, log, rpc_port


def start_engine(binary, work, rpc_port, socket_name, gateway):
    work = pathlib.Path(work)
    sock = work / socket_name
    log = open(work / (socket_name + '.log'), 'ab')
    env = os.environ.copy()
    env.update({
        'ENGINE_WARM_HTTP_RACE': '1',
        'IPFS_FALLBACK_GATEWAYS': '',
        'ENGINE_FLAP_GATEWAY': gateway,
        'ENGINE_PUMP_GATEWAY': '',
        'ENABLE_UNIXFS_PATHS': '0',
        'ENABLE_DAG_BATCH': 'auto',
        'INTAKE_WANTFEED_ENABLED': '0',
    })
    proc = subprocess.Popen([
        str(pathlib.Path(binary).resolve()), '-socket', str(sock), '-kubo', f'http://127.0.0.1:{rpc_port}', '-peers', m.DUMMY_PEER,
    ], cwd=work, stdout=log, stderr=subprocess.STDOUT, env=env)
    m.wait_engine(proc, sock)
    return proc, log, sock


def stop(proc, log):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(5)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait(5)
    log.close()


def post_task(sock, cid):
    started = time.time()
    row = m.unix_json(sock, 'POST', '/v1/tasks', {
        'cid': cid, 'kind': 'image', 'source': 'solana', 'priority': 'confirmed', 'upstream': 'flap',
    }, timeout=20)
    row['wall_ms'] = round((time.time() - started) * 1000, 2)
    return row


def sample(binary, cid, gateway, work, restart=True):
    work = pathlib.Path(work)
    kubo = kubo_log = None
    engine = engine_log = None
    try:
        kubo, kubo_log, rpc_port = start_kubo(work)
        engine, engine_log, sock = start_engine(binary, work, rpc_port, 'engine1.sock', gateway)
        warm = post_task(sock, cid)
        if warm.get('http_status') != 200:
            raise RuntimeError('warm failed: ' + json.dumps(warm, sort_keys=True))
        if restart:
            stop(engine, engine_log)
            engine = engine_log = None
            time.sleep(0.05)
            engine, engine_log, sock = start_engine(binary, work, rpc_port, 'engine2.sock', gateway)
        repeat = post_task(sock, cid)
        return {'warm': warm, 'repeat': repeat}
    finally:
        if engine is not None:
            stop(engine, engine_log)
        if kubo is not None:
            stop(kubo, kubo_log)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--old', default=str(ROOT / 'runs/r286/bin/acceleratord-main'))
    ap.add_argument('--new', default=str(ROOT / 'runs/r286/bin/acceleratord-local-lane'))
    ap.add_argument('--cid', default='QmRc1W1jPyRVoNsdErcGUvBKCXr3FhRTNeoaiRyTjwfABH')
    ap.add_argument('--body-file', default=str(ROOT / 'runs/r266/large-body.bin'))
    ap.add_argument('--pairs', type=int, default=6)
    ap.add_argument('--chunk-delay-ms', type=int, default=2)
    ap.add_argument('--out', default=str(ROOT / 'runs/r286/local-lane.json'))
    ap.add_argument('--no-restart', action='store_true')
    args = ap.parse_args()
    body = pathlib.Path(args.body_file).read_bytes()
    upstream = mod.ThrottledUpstream(args.cid, body, chunk_delay_ms=args.chunk_delay_ms)
    gateway = f'http://127.0.0.1:{upstream.port}'
    rows = []
    try:
        with tempfile.TemporaryDirectory(dir=ROOT / 'runs/r286') as tmp:
            for i in range(args.pairs):
                order = ['old', 'new'] if i % 2 == 0 else ['new', 'old']
                pair = {'index': i, 'order': order}
                for arm in order:
                    binary = args.old if arm == 'old' else args.new
                    one = pathlib.Path(tmp) / f'{i}-{arm}'
                    one.mkdir()
                    try:
                        pair[arm] = sample(binary, args.cid, gateway, one, restart=not args.no_restart)
                    except Exception as exc:
                        pair[arm] = {'error': str(exc)}
                    print(json.dumps({'pair': i, 'arm': arm, 'result': pair[arm]}, sort_keys=True), flush=True)
                rows.append(pair)
    finally:
        upstream.close()
    valid = []
    for pair in rows:
        old, new = pair.get('old', {}), pair.get('new', {})
        if old.get('repeat', {}).get('http_status') == 200 and new.get('repeat', {}).get('http_status') == 200:
            valid.append((old['repeat'], new['repeat']))
    summary = {
        'cid': args.cid,
        'pairs': len(rows),
        'valid_pairs': len(valid),
        'old_winner_counts': {},
        'new_winner_counts': {},
        'old_repeat_wall_median': statistics.median(x[0]['wall_ms'] for x in valid) if valid else None,
        'new_repeat_wall_median': statistics.median(x[1]['wall_ms'] for x in valid) if valid else None,
        'paired_new_minus_old_median': statistics.median(x[1]['wall_ms'] - x[0]['wall_ms'] for x in valid) if valid else None,
        'old_repeat_fetch_median': statistics.median(x[0]['fetch_ms'] for x in valid) if valid else None,
        'new_repeat_fetch_median': statistics.median(x[1]['fetch_ms'] for x in valid) if valid else None,
        'new_faster_pairs': sum(x[1]['wall_ms'] < x[0]['wall_ms'] for x in valid),
        'old_faster_pairs': sum(x[1]['wall_ms'] > x[0]['wall_ms'] for x in valid),
        'rows': rows,
    }
    for old, new in valid:
        summary['old_winner_counts'][old.get('root_peer', '')] = summary['old_winner_counts'].get(old.get('root_peer', ''), 0) + 1
        summary['new_winner_counts'][new.get('root_peer', '')] = summary['new_winner_counts'].get(new.get('root_peer', ''), 0) + 1
    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({k: v for k, v in summary.items() if k != 'rows'}, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
