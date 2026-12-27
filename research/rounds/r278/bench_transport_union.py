"""Concurrent production-shaped transport race benchmark for R278.

Both arms fetch the same CID at the same time from fresh embedded Kubo/engine
pairs. This avoids sequential remote-warming bias. Trustless HTTP remains
enabled with production-shaped pump/flap upstream and Filebase fallback
candidates; services are isolated loopback Kubo/engine instances, while upstream content is real public
IPFS content.
"""
import argparse
import importlib.util
import json
import os
import pathlib
import statistics
import subprocess
import tempfile
import threading
import time

spec = importlib.util.spec_from_file_location('bench', pathlib.Path(__file__).resolve().parents[1] / 'r265' / 'bench_readd.py')
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
ROOT = pathlib.Path(__file__).resolve().parents[3]
PEERS = '/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4,/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ'

class Arm:
    def __init__(self, binary, work, batch_mode, peers):
        self.binary = pathlib.Path(binary).resolve()
        self.work = pathlib.Path(work)
        self.batch_mode = batch_mode
        self.peers = peers
        self.kubo = None
        self.engine = None
        self.kubo_log = None
        self.engine_log = None
        self.sock = self.work / 'engine.sock'
    def start(self):
        self.work.mkdir(parents=True)
        kubo_dir = self.work / 'kubo'
        kubo_dir.mkdir()
        self.kubo_log = open(self.work / 'kubo.log', 'wb')
        env = os.environ.copy()
        env['LAB_PREHEAT_RPC'] = '1'
        self.rpc_port = m.free_port()
        env['LAB_RPC_LISTEN'] = f'127.0.0.1:{self.rpc_port}'
        env['LAB_GATEWAY_LISTEN'] = f'127.0.0.1:{m.free_port()}'
        self.kubo = subprocess.Popen([str(ROOT / 'bin/ab-kubo')], cwd=kubo_dir, stdout=self.kubo_log, stderr=subprocess.STDOUT, env=env)
        m.wait_kubo(self.rpc_port, kubo_dir / 'peer-id', self.kubo)
        self.engine_log = open(self.work / 'engine.log', 'wb')
        env = os.environ.copy()
        env.update({
            'ENGINE_WARM_HTTP_RACE': '1',
            'IPFS_FALLBACK_GATEWAYS': 'https://ipfs.filebase.io',
            'ENGINE_PUMP_GATEWAY': 'https://pump.mypinata.cloud',
            'ENGINE_FLAP_GATEWAY': 'https://flap.mypinata.cloud',
            'ENABLE_UNIXFS_PATHS': '0',
            'ENABLE_DAG_BATCH': self.batch_mode,
            'GATEWAY_FILEBASE_FALLBACK': '1',
            'INTAKE_WANTFEED_ENABLED': '0',
        })
        self.engine = subprocess.Popen([
            str(self.binary), '-socket', str(self.sock), '-kubo', f'http://127.0.0.1:{self.rpc_port}', '-peers', self.peers,
        ], cwd=self.work, stdout=self.engine_log, stderr=subprocess.STDOUT, env=env)
        m.wait_engine(self.engine, self.sock)
    def fetch(self, cid, timeout=15):
        started = time.time()
        row = m.unix_json(self.sock, 'POST', '/v1/tasks', {
            'cid': cid, 'kind': 'image', 'source': 'solana', 'priority': 'confirmed', 'upstream': 'pump',
        }, timeout=timeout)
        row['wall_ms'] = round((time.time() - started) * 1000, 2)
        try:
            for line in (self.work / 'engine.log').read_text().splitlines():
                event = json.loads(line)
                if event.get('msg') != 'bitswap_writeback' or event.get('cid') != cid:
                    continue
                row['written'] = event.get('written')
                row['write_ok'] = event.get('write_ok')
                row['flight_transfer_bytes'] = sum(int(v.get('bytes') or 0) for v in (event.get('transfers') or {}).values())
                row['http_payload_bytes'] = sum(int(v.get('payload_bytes') or 0) for v in (event.get('http_transfers') or {}).values())
        except Exception:
            pass
        return row
    def close(self):
        if self.engine is not None and self.engine.poll() is None:
            self.engine.terminate()
            try:self.engine.wait(4)
            except subprocess.TimeoutExpired:self.engine.kill();self.engine.wait()
        if self.kubo is not None and self.kubo.poll() is None:
            self.kubo.terminate()
            try:self.kubo.wait(6)
            except subprocess.TimeoutExpired:self.kubo.kill();self.kubo.wait()
        for fh in (self.engine_log, self.kubo_log):
            if fh is not None:fh.close()

def pair_once(index, work, args):
    work = pathlib.Path(work)
    arms = {
        'old': Arm(args.old, work / 'old', args.batch_mode, args.peers),
        'new': Arm(args.new, work / 'new', args.batch_mode, args.peers),
    }
    out = {'index': index}
    try:
        for arm in arms.values(): arm.start()
        results = {}
        def run(name):
            try:results[name] = arms[name].fetch(args.cid, args.timeout)
            except Exception as exc:results[name] = {'error': str(exc)}
        threads = [threading.Thread(target=run, args=(name,)) for name in ('old', 'new')]
        for t in threads:t.start()
        for t in threads:t.join(args.timeout + 5)
        out.update(results)
        return out
    finally:
        for arm in arms.values():arm.close()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--old', default=str(ROOT / 'runs/r278/bin/acceleratord-width8'))
    ap.add_argument('--new', default=str(ROOT / 'runs/r278/bin/acceleratord-union'))
    ap.add_argument('--cid', default='bafybeigxlj7wttsdbwpcshhzikopq4d5cllvzgcoshs6zrc46teyp5gvfi')
    ap.add_argument('--pairs', type=int, default=6)
    ap.add_argument('--batch-mode', default='auto')
    ap.add_argument('--peers', default=PEERS)
    ap.add_argument('--timeout', type=int, default=15)
    ap.add_argument('--out', default=str(ROOT / 'runs/r278/transport-union-concurrent.json'))
    args = ap.parse_args()
    rows = []
    with tempfile.TemporaryDirectory(dir=ROOT / 'runs/r278') as tmp:
        for i in range(args.pairs):
            one = pair_once(i, pathlib.Path(tmp) / str(i), args)
            rows.append(one)
            print(json.dumps(one, sort_keys=True), flush=True)
    valid = []
    for pair in rows:
        old, new = pair.get('old', {}), pair.get('new', {})
        if old.get('http_status') == 200 and new.get('http_status') == 200:
            valid.append((old['wall_ms'], new['wall_ms'], new['wall_ms'] - old['wall_ms'], old, new))
    summary = {
        'cid': args.cid, 'batch_mode': args.batch_mode, 'pairs': len(rows), 'valid_pairs': len(valid),
        'old_wall_median': statistics.median(x[0] for x in valid) if valid else None,
        'new_wall_median': statistics.median(x[1] for x in valid) if valid else None,
        'paired_new_minus_old_median': statistics.median(x[2] for x in valid) if valid else None,
        'new_faster_pairs': sum(x[2] < 0 for x in valid),
        'old_faster_pairs': sum(x[2] > 0 for x in valid),
        'old_transfer_median': statistics.median(x[3].get('flight_transfer_bytes') or 0 for x in valid) if valid else None,
        'new_transfer_median': statistics.median(x[4].get('flight_transfer_bytes') or 0 for x in valid) if valid else None,
        'old_http_payload_median': statistics.median(x[3].get('http_payload_bytes') or 0 for x in valid) if valid else None,
        'new_http_payload_median': statistics.median(x[4].get('http_payload_bytes') or 0 for x in valid) if valid else None,
        'rows': rows,
    }
    pathlib.Path(args.out).write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({k: v for k, v in summary.items() if k != 'rows'}, indent=2, sort_keys=True))

if __name__ == '__main__':
    main()
