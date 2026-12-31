#!/usr/bin/env python3
"""Isolated R284 benchmark for bare-CID metadata image derivation.

Both arms fetch the same CIDv0 metadata whose image field is a bare CID. The
loopback upstream throttles the 4MiB image body. The harness submits the image
immediately after the metadata task receipt, matching the external producer's
fastest possible behavior; a join_early/recent image receipt proves the engine
started earlier from the verified metadata root instead of waiting for that
external control path.
"""
import argparse
import importlib.util
import json
import pathlib
import statistics
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

spec = importlib.util.spec_from_file_location('bench', pathlib.Path(__file__).resolve().parents[1] / 'r265' / 'bench_readd.py')
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
ROOT = pathlib.Path(__file__).resolve().parents[3]

METADATA_CID = 'QmXkx1YhuoLLSTzDngNGCZXZycEdhi9B5BKmW25SzJ7oYL'
IMAGE_CID = 'bafybeie6ffbvrl7kolr7etumc7dbtb6st7kniy6ktromoe6ugganxnpvzi'
METADATA_BODY = b'{"image":"bafybeie6ffbvrl7kolr7etumc7dbtb6st7kniy6ktromoe6ugganxnpvzi","name":"r284"}'

class ThrottledUpstream:
    def __init__(self, bodies, chunk_bytes=65536, chunk_delay_ms=2):
        self.bodies = bodies
        self.chunk_bytes = chunk_bytes
        self.chunk_delay_ms = chunk_delay_ms
        outer = self
        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            def log_message(self, *_args):
                return
            def do_GET(self):
                key = self.path.removeprefix('/ipfs/')
                body = outer.bodies.get(key)
                if body is None:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header('Content-Type', 'application/octet-stream')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                for at in range(0, len(body), outer.chunk_bytes):
                    self.wfile.write(body[at:at+outer.chunk_bytes])
                    self.wfile.flush()
                    time.sleep(outer.chunk_delay_ms / 1000)
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
    def close(self):
        self.server.shutdown()
        self.server.server_close()

def sample(binary, upstream, work, submit_delay_ms):
    work = pathlib.Path(work)
    kubo_dir = work / 'kubo'
    kubo_dir.mkdir(parents=True)
    import os, subprocess
    kubo_log = open(work / 'kubo.log', 'wb')
    env = os.environ.copy()
    env['LAB_PREHEAT_RPC'] = '1'
    rpc_port = m.free_port()
    env['LAB_RPC_LISTEN'] = f'127.0.0.1:{rpc_port}'
    gateway_port = m.free_port()
    env['LAB_GATEWAY_LISTEN'] = f'127.0.0.1:{gateway_port}'
    kubo = subprocess.Popen([str(ROOT / 'bin/ab-kubo')], cwd=kubo_dir, stdout=kubo_log, stderr=subprocess.STDOUT, env=env)
    engine = None
    engine_log = None
    try:
        m.wait_kubo(rpc_port, kubo_dir / 'peer-id', kubo)
        socket = work / 'engine.sock'
        engine_log = open(work / 'engine.log', 'wb')
        env = os.environ.copy()
        env.update({
            'ENGINE_WARM_HTTP_RACE': '1',
            'IPFS_FALLBACK_GATEWAYS': '',
            'ENABLE_UNIXFS_PATHS': '0',
            'ENABLE_DAG_BATCH': 'auto',
            'ENGINE_PUMP_GATEWAY': '',
            'ENGINE_FLAP_GATEWAY': upstream,
            'INTAKE_WANTFEED_ENABLED': '0',
        })
        engine = subprocess.Popen([
            str(binary), '-socket', str(socket), '-kubo', f'http://127.0.0.1:{rpc_port}', '-peers', m.DUMMY_PEER,
        ], cwd=work, stdout=engine_log, stderr=subprocess.STDOUT, env=env)
        m.wait_engine(engine, socket)
        started = time.time()
        meta = m.unix_json(socket, 'POST', '/v1/tasks', {
            'cid': METADATA_CID, 'kind': 'metadata', 'source': 'bsc', 'priority': 'confirmed', 'upstream': 'flap',
        }, timeout=12)
        meta_done = time.time()
        if submit_delay_ms:
            time.sleep(submit_delay_ms / 1000)
        # Production fetchd does not receive metadata bytes in the task receipt;
        # it re-reads the object locally before parsing the image reference.
        import urllib.request
        with urllib.request.urlopen(f'http://127.0.0.1:{gateway_port}/ipfs/{METADATA_CID}', timeout=3) as res:
            metadata_body = res.read(1 << 20)
        if metadata_body != METADATA_BODY:
            raise RuntimeError('metadata local read mismatch')
        image = m.unix_json(socket, 'POST', '/v1/tasks', {
            'cid': IMAGE_CID, 'kind': 'image', 'source': 'bsc', 'priority': 'confirmed', 'upstream': 'flap',
        }, timeout=12)
        end = time.time()
        return {
            'metadata': meta,
            'image': image,
            'metadata_wall_ms': round((meta_done - started) * 1000, 2),
            'image_wall_after_metadata_ms': round((end - meta_done) * 1000, 2),
            'total_wall_ms': round((end - started) * 1000, 2),
        }
    finally:
        if engine is not None and engine.poll() is None:
            engine.terminate()
            try:engine.wait(4)
            except subprocess.TimeoutExpired:engine.kill();engine.wait()
        if engine_log is not None:engine_log.close()
        if kubo.poll() is None:
            kubo.terminate()
            try:kubo.wait(6)
            except subprocess.TimeoutExpired:kubo.kill();kubo.wait()
        kubo_log.close()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--old', default=str(ROOT / 'runs/r284/bin/acceleratord-w4'))
    ap.add_argument('--new', default=str(ROOT / 'runs/r284/bin/acceleratord-bare-image'))
    ap.add_argument('--body-file', default=str(ROOT / 'runs/r266/large-body.bin'))
    ap.add_argument('--pairs', type=int, default=5)
    ap.add_argument('--submit-delay-ms', type=int, default=0)
    ap.add_argument('--chunk-delay-ms', type=int, default=2)
    ap.add_argument('--out', default=str(ROOT / 'runs/r284/bare-image-lead.json'))
    args = ap.parse_args()
    bodies = {METADATA_CID: METADATA_BODY, IMAGE_CID: pathlib.Path(args.body_file).read_bytes()}
    upstream = ThrottledUpstream(bodies, chunk_delay_ms=args.chunk_delay_ms)
    rows = []
    try:
        with tempfile.TemporaryDirectory(dir=ROOT / 'runs/r284') as tmp:
            for i in range(args.pairs):
                order = ['old', 'new'] if i % 2 == 0 else ['new', 'old']
                pair = {'index': i, 'order': order}
                for name in order:
                    binary = pathlib.Path(args.old if name == 'old' else args.new).resolve()
                    pair[name] = sample(binary, f'http://127.0.0.1:{upstream.port}', pathlib.Path(tmp) / f'{i}-{name}', args.submit_delay_ms)
                    print(json.dumps({'pair': i, 'arm': name, 'result': pair[name]}, sort_keys=True), flush=True)
                rows.append(pair)
    finally:
        upstream.close()
    valid = []
    states = {'old': {}, 'new': {}}
    for pair in rows:
        old, new = pair.get('old', {}), pair.get('new', {})
        for name, row in (('old', old), ('new', new)):
            state = row.get('image', {}).get('state')
            states[name][state] = states[name].get(state, 0) + 1
        if old.get('image', {}).get('http_status') == 200 and new.get('image', {}).get('http_status') == 200:
            valid.append((old['total_wall_ms'], new['total_wall_ms'], new['total_wall_ms'] - old['total_wall_ms']))
    summary = {
        'metadata_cid': METADATA_CID,
        'image_cid': IMAGE_CID,
        'pairs': len(rows),
        'valid_pairs': len(valid),
        'image_states': states,
        'submit_delay_ms': args.submit_delay_ms,
        'chunk_delay_ms': args.chunk_delay_ms,
        'old_total_median_ms': statistics.median(x[0] for x in valid) if valid else None,
        'new_total_median_ms': statistics.median(x[1] for x in valid) if valid else None,
        'paired_new_minus_old_median_ms': statistics.median(x[2] for x in valid) if valid else None,
        'new_faster_pairs': sum(x[2] < 0 for x in valid),
        'old_faster_pairs': sum(x[2] > 0 for x in valid),
        'rows': rows,
    }
    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({k: v for k, v in summary.items() if k != 'rows'}, indent=2, sort_keys=True))

if __name__ == '__main__':
    main()
