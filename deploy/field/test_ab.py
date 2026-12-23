import asyncio
import base64
import hashlib
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import ab


def test_stats():
    def ok(ms, sha='image'):
        return dict(meta_sha='meta', image_sha=sha, ms=ms)
    fail = dict(stage='image', error='timeout')
    x = ab.summarize([(ok(200),ok(100)), (fail,ok(300)), (ok(100),fail),
                      (ok(1),ok(3,'other')), (fail,fail)])
    assert (x['a_only'], x['b_only'], x['failed_both'], x['mismatch']) == (1,1,1,1)
    assert x['matched'] == x['b_wins'] == 1 and x['b_saved_p50_ms'] == 100
    assert x['A']['success_pct'] == 60 and x['B']['p95_ms'] == 300
    assert ab.summarize([])['b_saved_p50_ms'] is None


def test_dual_read(monkeypatch):
    monkeypatch.setenv('BSC_WSS','wss://localhost')
    def raw(data):
        return 'b'+base64.b32encode(bytes.fromhex('01551220')+hashlib.sha256(data).digest()).decode().lower().rstrip('=')
    image = b'\x89PNG\r\n\x1a\n'+bytes(300000)
    meta = json.dumps(dict(image='ipfs://'+raw(image))).encode()
    files = {'/ipfs/'+raw(image):image, '/ipfs/'+raw(meta):meta}
    requests = []
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            body = files[self.path]
            self.send_response(200)
            self.send_header('Content-Length',str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    with ThreadingHTTPServer(('127.0.0.1',0), Handler) as srv:
        threading.Thread(target=srv.serve_forever,daemon=True).start()
        base = 'http://127.0.0.1:'+str(srv.server_port)
        try:
            b = ab.Benchmark((base,base),1,2)
            asyncio.run(b.pair(raw(meta),ab.time.monotonic(),True))
            assert ab.summarize(b.pairs)['matched']==1
            assert len(requests)==4
            monkeypatch.setenv('AB_DECODE','1')
            assert ab.measure(base,raw(meta),ab.time.monotonic(),2)['error']=='image_format'
            files['/ipfs/'+raw(image)] = image+b'x'
            assert ab.measure(base,raw(meta),ab.time.monotonic(),2)['error']=='digest'
        finally:
            srv.shutdown()


def test_benchmark_uses_first_websocket(monkeypatch):
    monkeypatch.setenv('BSC_WSS', 'wss://one.example,wss://two.example')
    bench = ab.Benchmark(('http://a', 'http://b'), 1, 2)
    assert bench.args.bsc_wss == 'wss://one.example'


def test_kubo_path_breakdown():
    row = dict(stage='image', error='timeout', meta_ms=12, meta_winner='kubo',
               meta_flight='join_warm', meta_bitswap='pending')
    paths = ab.summarize([(row,row)])['b_paths']
    assert paths['meta']==dict(winner={'kubo':1},flight={'join_warm':1},bitswap={'pending':1})
    assert paths['image']['bitswap']=={'unknown':1}
