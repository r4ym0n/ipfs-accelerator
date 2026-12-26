"""Isolated steady-state streaming-CAR writeback benchmark for R268."""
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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

spec = importlib.util.spec_from_file_location('bench', pathlib.Path(__file__).resolve().parents[1] / 'r265' / 'bench_readd.py')
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
ROOT = pathlib.Path(__file__).resolve().parents[3]

class CarServer:
    def __init__(self, car_dir, chunk_bytes=65536, chunk_delay_ms=2):
        self.car_dir = pathlib.Path(car_dir)
        self.chunk_bytes = chunk_bytes
        self.chunk_delay = chunk_delay_ms / 1000
        outer = self
        class H(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            def log_message(self, *args):
                pass
            def do_GET(self):
                c = self.path.removeprefix('/ipfs/').split('?')[0]
                path = outer.car_dir / (c + '.car')
                if not path.exists() or 'format=car' not in self.path:
                    self.send_error(404)
                    return
                data = path.read_bytes()
                self.send_response(200)
                self.send_header('Content-Type', 'application/vnd.ipld.car')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                for at in range(0, len(data), outer.chunk_bytes):
                    self.wfile.write(data[at:at+outer.chunk_bytes])
                    self.wfile.flush()
                    if outer.chunk_delay:
                        time.sleep(outer.chunk_delay)
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), H)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
    def close(self):
        self.server.shutdown()
        self.server.server_close()

def sample_arm(binary, cids, gateway, work):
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
    eng = None
    try:
        m.wait_kubo(rpc_port, kubo_dir / 'peer-id', kubo)
        sock = work / 'engine.sock'
        engine_log = open(work / 'engine.log', 'wb')
        env = os.environ.copy()
        env.update({
            'ENGINE_WARM_HTTP_RACE': '1',
            'IPFS_FALLBACK_GATEWAYS': gateway,
            'ENGINE_PUMP_GATEWAY': '',
            'ENGINE_FLAP_GATEWAY': '',
            'ENABLE_UNIXFS_PATHS': '0',
            'ENABLE_DAG_BATCH': 'auto',
        })
        eng = subprocess.Popen([
            str(pathlib.Path(binary).resolve()), '-socket', str(sock), '-kubo', f'http://127.0.0.1:{rpc_port}', '-peers', m.DUMMY_PEER,
        ], cwd=work, stdout=engine_log, stderr=subprocess.STDOUT, env=env)
        m.wait_engine(eng, sock)
        rows = []
        for rep in range(2):
            for c in cids:
                started = time.time()
                row = m.unix_json(sock, 'POST', '/v1/tasks', {
                    'cid': c, 'kind': 'image', 'source': 'solana', 'priority': 'confirmed', 'upstream': 'pump',
                }, timeout=15)
                row['wall_ms'] = round((time.time() - started) * 1000, 2)
                row['rep'] = rep
                rows.append(row)
        return rows
    finally:
        if eng is not None and eng.poll() is None:
            eng.terminate(); eng.wait(5)
        if kubo.poll() is None:
            kubo.terminate(); kubo.wait(5)
        kubo_log.close()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--old', default=str(ROOT / 'runs/r268/acceleratord-old'))
    ap.add_argument('--new', default=str(ROOT / 'runs/r268/acceleratord-new'))
    ap.add_argument('--car-dir', default=str(ROOT / 'runs/r268/cars'))
    ap.add_argument('--cids', default=str(ROOT / 'runs/r268/cids.json'))
    ap.add_argument('--chunk-delay-ms', type=int, default=2)
    ap.add_argument('--out', default=str(ROOT / 'runs/r268/stream-car.json'))
    args = ap.parse_args()
    cids = json.loads(pathlib.Path(args.cids).read_text())
    server = CarServer(args.car_dir, chunk_delay_ms=args.chunk_delay_ms)
    gateway = f'http://127.0.0.1:{server.port}'
    out = {}
    try:
        with tempfile.TemporaryDirectory(dir=ROOT / 'runs/r268') as tmp:
            for arm in ('old', 'new'):
                binary = args.old if arm == 'old' else args.new
                one = pathlib.Path(tmp) / arm
                one.mkdir()
                out[arm] = sample_arm(binary, cids, gateway, one)
    finally:
        server.close()
    summary = {'rows': out}
    for arm, rows in out.items():
        valid = [r for r in rows if r.get('http_status') == 200 and r.get('rep') == 1]
        summary[arm] = {
            'n': len(valid),
            'fetch_median': statistics.median(r['fetch_ms'] for r in valid) if valid else None,
            'total_median': statistics.median(r['total_ms'] for r in valid) if valid else None,
            'wall_median': statistics.median(r['wall_ms'] for r in valid) if valid else None,
            'after_median': statistics.median(r['total_ms'] - r['fetch_ms'] for r in valid) if valid else None,
        }
    pathlib.Path(args.out).write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({k: v for k, v in summary.items() if k != 'rows'}, indent=2, sort_keys=True))

if __name__ == '__main__':
    main()
