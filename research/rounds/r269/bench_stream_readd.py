"""Isolated streaming-readd benchmark for R269."""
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

class ThrottledUpstream:
    def __init__(self, cid, body, chunk_bytes=65536, chunk_delay_ms=2):
        self.cid = cid
        self.body = body
        self.chunk_bytes = chunk_bytes
        self.chunk_delay = chunk_delay_ms / 1000
        outer = self
        class H(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            def log_message(self, *args):
                pass
            def do_GET(self):
                if self.path != '/ipfs/' + outer.cid:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header('Content-Type', 'application/octet-stream')
                self.send_header('Content-Length', str(len(outer.body)))
                self.end_headers()
                for at in range(0, len(outer.body), outer.chunk_bytes):
                    self.wfile.write(outer.body[at:at+outer.chunk_bytes])
                    self.wfile.flush()
                    if outer.chunk_delay:
                        time.sleep(outer.chunk_delay)
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), H)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
    def close(self):
        self.server.shutdown()
        self.server.server_close()

def sample(binary, cid, gateway, work):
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
            'IPFS_FALLBACK_GATEWAYS': '',
            'ENGINE_FLAP_GATEWAY': '',
            'ENABLE_UNIXFS_PATHS': '0',
            'ENABLE_DAG_BATCH': 'auto',
            'ENGINE_PUMP_GATEWAY': gateway,
        })
        eng = subprocess.Popen([
            str(pathlib.Path(binary).resolve()), '-socket', str(sock), '-kubo', f'http://127.0.0.1:{rpc_port}', '-peers', m.DUMMY_PEER,
        ], cwd=work, stdout=engine_log, stderr=subprocess.STDOUT, env=env)
        m.wait_engine(eng, sock)
        started = time.time()
        row = m.unix_json(sock, 'POST', '/v1/tasks', {
            'cid': cid, 'kind': 'image', 'source': 'solana', 'priority': 'confirmed', 'upstream': 'pump',
        }, timeout=15)
        row['wall_ms'] = round((time.time() - started) * 1000, 2)
        return row
    finally:
        if eng is not None and eng.poll() is None:
            eng.terminate(); eng.wait(5)
        if kubo.poll() is None:
            kubo.terminate(); kubo.wait(5)
        kubo_log.close()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--old', default=str(ROOT / 'runs/r268/acceleratord-new'))
    ap.add_argument('--new', default=str(ROOT / 'runs/r269-acceleratord-new'))
    ap.add_argument('--cid', default='bafybeie6ffbvrl7kolr7etumc7dbtb6st7kniy6ktromoe6ugganxnpvzi')
    ap.add_argument('--body-file', default=str(ROOT / 'runs/r266/large-body.bin'))
    ap.add_argument('--pairs', type=int, default=8)
    ap.add_argument('--chunk-delay-ms', type=int, default=2)
    ap.add_argument('--out', default=str(ROOT / 'runs/r269/stream-readd.json'))
    args = ap.parse_args()
    body = pathlib.Path(args.body_file).read_bytes()
    upstream = ThrottledUpstream(args.cid, body, chunk_delay_ms=args.chunk_delay_ms)
    gateway = f'http://127.0.0.1:{upstream.port}'
    rows = []
    try:
        with tempfile.TemporaryDirectory(dir=ROOT / 'runs/r269') as tmp:
            for i in range(args.pairs):
                order = ['old', 'new'] if i % 2 == 0 else ['new', 'old']
                pair = {'index': i, 'order': order}
                for arm in order:
                    binary = args.old if arm == 'old' else args.new
                    one = pathlib.Path(tmp) / f'{i}-{arm}'
                    one.mkdir()
                    try:
                        pair[arm] = sample(binary, args.cid, gateway, one)
                    except Exception as exc:
                        pair[arm] = {'error': str(exc)}
                    print(json.dumps({'pair': i, 'arm': arm, 'result': pair[arm]}, sort_keys=True), flush=True)
                rows.append(pair)
    finally:
        upstream.close()
    valid = []
    for pair in rows:
        old, new = pair.get('old', {}), pair.get('new', {})
        if old.get('http_status') == 200 and new.get('http_status') == 200:
            valid.append((old['wall_ms'], new['wall_ms'], new['wall_ms'] - old['wall_ms'], old, new))
    summary = {
        'cid': args.cid,
        'body_bytes': len(body),
        'chunk_delay_ms': args.chunk_delay_ms,
        'pairs': len(rows),
        'valid_pairs': len(valid),
        'old_wall_median': statistics.median(x[0] for x in valid) if valid else None,
        'new_wall_median': statistics.median(x[1] for x in valid) if valid else None,
        'paired_new_minus_old_median': statistics.median(x[2] for x in valid) if valid else None,
        'old_fetch_median': statistics.median(x[3]['fetch_ms'] for x in valid) if valid else None,
        'new_fetch_median': statistics.median(x[4]['fetch_ms'] for x in valid) if valid else None,
        'old_after_median': statistics.median(x[3]['total_ms'] - x[3]['fetch_ms'] for x in valid) if valid else None,
        'new_after_median': statistics.median(x[4]['total_ms'] - x[4]['fetch_ms'] for x in valid) if valid else None,
        'rows': rows,
    }
    pathlib.Path(args.out).write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({k: v for k, v in summary.items() if k != 'rows'}, indent=2, sort_keys=True))

if __name__ == '__main__':
    main()
