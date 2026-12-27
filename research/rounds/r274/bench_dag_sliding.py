"""Isolated pure-Bitswap DAG scheduler benchmark for R274.

Runs old/new acceleratord binaries against a fresh embedded Kubo for every
sample. Trustless HTTP is disabled so the measured retrieval path is direct
Bitswap only. Uses only loopback/private sockets and never touches production.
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
ROOT = pathlib.Path(__file__).resolve().parents[3]
PEERS = '/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4,/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ'


def sample(binary, cid, work, batch_mode, peers):
    work = pathlib.Path(work)
    kubo_dir = work / 'kubo'
    kubo_dir.mkdir()
    kubo_log = open(work / 'kubo.log', 'wb')
    env = os.environ.copy()
    env['LAB_PREHEAT_RPC'] = '1'
    rpc_port = m.free_port()
    env['LAB_RPC_LISTEN'] = f'127.0.0.1:{rpc_port}'
    env['LAB_GATEWAY_LISTEN'] = f'127.0.0.1:{m.free_port()}'
    kubo = subprocess.Popen([str(ROOT / 'bin/ab-kubo')], cwd=kubo_dir, stdout=kubo_log, stderr=subprocess.STDOUT, env=env)
    engine = None
    engine_log = None
    try:
        m.wait_kubo(rpc_port, kubo_dir / 'peer-id', kubo)
        sock = work / 'engine.sock'
        engine_log = open(work / 'engine.log', 'wb')
        env = os.environ.copy()
        env.update({
            'ENGINE_WARM_HTTP_RACE': '0',
            'IPFS_FALLBACK_GATEWAYS': '',
            'ENGINE_PUMP_GATEWAY': '',
            'ENGINE_FLAP_GATEWAY': '',
            'ENABLE_UNIXFS_PATHS': '0',
            'ENABLE_DAG_BATCH': batch_mode,
            'INTAKE_WANTFEED_ENABLED': '0',
        })
        engine = subprocess.Popen([
            str(pathlib.Path(binary).resolve()), '-socket', str(sock), '-kubo', f'http://127.0.0.1:{rpc_port}', '-peers', peers,
        ], cwd=work, stdout=engine_log, stderr=subprocess.STDOUT, env=env)
        m.wait_engine(engine, sock)
        started = time.time()
        row = m.unix_json(sock, 'POST', '/v1/tasks', {
            'cid': cid, 'kind': 'image', 'source': 'solana', 'priority': 'confirmed', 'upstream': 'pump',
        }, timeout=15)
        row['wall_ms'] = round((time.time() - started) * 1000, 2)
        try:
            for line in (work / 'engine.log').read_text().splitlines():
                event = json.loads(line)
                if event.get('msg') != 'bitswap_writeback' or event.get('cid') != cid:
                    continue
                row['written'] = event.get('written')
                row['write_ok'] = event.get('write_ok')
                row['flight_transfer_bytes'] = sum(int(v.get('bytes') or 0) for v in (event.get('transfers') or {}).values())
                row['flight_transfer_blocks'] = sum(int(v.get('blocks') or 0) for v in (event.get('transfers') or {}).values())
        except Exception:
            pass
        return row
    finally:
        if engine is not None and engine.poll() is None:
            engine.terminate()
            try:
                engine.wait(4)
            except subprocess.TimeoutExpired:
                engine.kill(); engine.wait()
        if engine_log is not None:
            engine_log.close()
        if kubo.poll() is None:
            kubo.terminate()
            try:
                kubo.wait(6)
            except subprocess.TimeoutExpired:
                kubo.kill(); kubo.wait()
        kubo_log.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--old', default=str(ROOT / 'runs/r274/acceleratord-width4'))
    ap.add_argument('--new', default=str(ROOT / 'runs/r274/acceleratord-sliding'))
    ap.add_argument('--cid', default='bafybeigxlj7wttsdbwpcshhzikopq4d5cllvzgcoshs6zrc46teyp5gvfi')
    ap.add_argument('--pairs', type=int, default=8)
    ap.add_argument('--batch-mode', default='0')
    ap.add_argument('--old-batch-mode')
    ap.add_argument('--new-batch-mode')
    ap.add_argument('--peers', default=PEERS)
    ap.add_argument('--out', default=str(ROOT / 'runs/r274/dag-sliding-bitswap.json'))
    args = ap.parse_args()
    rows = []
    with tempfile.TemporaryDirectory(dir=ROOT / 'runs/r274') as tmp:
        for i in range(args.pairs):
            order = ['old', 'new'] if i % 2 == 0 else ['new', 'old']
            pair = {'index': i, 'order': order}
            for arm in order:
                binary = args.old if arm == 'old' else args.new
                one = pathlib.Path(tmp) / f'{i}-{arm}'
                one.mkdir()
                try:
                    mode = args.batch_mode
                    if arm == 'old' and args.old_batch_mode is not None:
                        mode = args.old_batch_mode
                    if arm == 'new' and args.new_batch_mode is not None:
                        mode = args.new_batch_mode
                    pair[arm] = sample(binary, args.cid, one, mode, args.peers)
                except Exception as exc:
                    pair[arm] = {'error': str(exc)}
                print(json.dumps({'pair': i, 'arm': arm, 'result': pair[arm]}, sort_keys=True), flush=True)
            rows.append(pair)
    valid = []
    for pair in rows:
        old, new = pair.get('old', {}), pair.get('new', {})
        if old.get('http_status') == 200 and new.get('http_status') == 200:
            valid.append((old['wall_ms'], new['wall_ms'], new['wall_ms'] - old['wall_ms'], old, new))
    summary = {
        'cid': args.cid,
        'batch_mode': args.batch_mode,
        'old_batch_mode': args.old_batch_mode,
        'new_batch_mode': args.new_batch_mode,
        'pairs': len(rows),
        'valid_pairs': len(valid),
        'old_wall_median': statistics.median(x[0] for x in valid) if valid else None,
        'new_wall_median': statistics.median(x[1] for x in valid) if valid else None,
        'paired_new_minus_old_median': statistics.median(x[2] for x in valid) if valid else None,
        'new_faster_pairs': sum(x[2] < 0 for x in valid),
        'old_faster_pairs': sum(x[2] > 0 for x in valid),
        'old_fetch_median': statistics.median(x[3]['fetch_ms'] for x in valid) if valid else None,
        'new_fetch_median': statistics.median(x[4]['fetch_ms'] for x in valid) if valid else None,
        'old_transfer_median': statistics.median(x[3].get('flight_transfer_bytes') or 0 for x in valid) if valid else None,
        'new_transfer_median': statistics.median(x[4].get('flight_transfer_bytes') or 0 for x in valid) if valid else None,
        'rows': rows,
    }
    pathlib.Path(args.out).write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({k: v for k, v in summary.items() if k != 'rows'}, indent=2, sort_keys=True))

if __name__ == '__main__':
    main()
