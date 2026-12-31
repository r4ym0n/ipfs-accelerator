import asyncio
import base64
import hashlib
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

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
    monkeypatch.setenv('INTAKE_BSC_FLAP_WSS_ENDPOINT','wss://localhost')
    def raw(data):
        return 'b'+base64.b32encode(bytes.fromhex('01551220')+hashlib.sha256(data).digest()).decode().lower().rstrip('=')
    image = b'\x89PNG\r\n\x1a\n'+bytes(300000)
    meta = json.dumps(dict(image='ipfs://'+raw(image))).encode()
    files = {'/ipfs/'+raw(image):image, '/ipfs/'+raw(meta):meta}
    files.update({'/prefix'+path:body for path, body in list(files.items())})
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
            endpoints = [ab.make_endpoint('a',base), ab.make_endpoint('b',base+'/prefix')]
            b = ab.Benchmark(endpoints,1,2)
            asyncio.run(b.pair(raw(meta),ab.time.monotonic(),0))
            assert ab.summarize(b.pairs)['matched']==1
            assert len(requests)==4
            good = ab.measure(endpoints[0],raw(meta),ab.time.monotonic(),2)
            assert good['meta_bytes'] == len(meta) and good['image_bytes'] == len(image)
            assert good['bytes'] == len(meta)+len(image)
            assert 0 <= good['meta_ttfb_ms'] <= good['meta_ms']
            assert 0 <= good['image_ttfb_ms'] <= good['ms']
            monkeypatch.setenv('AB_DECODE','1')
            assert ab.measure(endpoints[0],raw(meta),ab.time.monotonic(),2)['error']=='image_format'
            files['/ipfs/'+raw(image)] = image+b'x'
            assert ab.measure(endpoints[0],raw(meta),ab.time.monotonic(),2)['error']=='digest'
        finally:
            srv.shutdown()


def test_benchmark_uses_first_websocket(monkeypatch):
    monkeypatch.setenv('INTAKE_BSC_FLAP_WSS_ENDPOINT', 'wss://one.example,wss://two.example')
    endpoints = [ab.make_endpoint('a','http://127.0.0.1:1'), ab.make_endpoint('b','http://127.0.0.1:2')]
    bench = ab.Benchmark(endpoints, 1, 2)
    assert bench.args.bsc_wss == 'wss://one.example'
    assert bench.endpoint == ''
    assert bench.root is ab.service.root


def test_kubo_path_breakdown():
    row = dict(stage='image', error='timeout', meta_ms=12, meta_winner='kubo',
               meta_flight='join_warm', meta_bitswap='pending')
    paths = ab.summarize([(row,row)])['b_paths']
    assert paths['meta']==dict(winner={'kubo':1},flight={'join_warm':1},bitswap={'pending':1})
    assert paths['image']['bitswap']=={'unknown':1}


def test_parse_endpoint_paths_and_templates(monkeypatch):
    monkeypatch.setenv('AB_ALLOW_REMOTE','1')
    eps = ab.parse_endpoints(
        'okg=https://fullnode-inner.okg.com/web3/fork/ipfs/rpc,'
        'acc=http://127.0.0.1:18080/ipfs/{cid}')
    assert eps[0].name == 'okg'
    assert eps[0].target('CID') == '/web3/fork/ipfs/rpc/ipfs/CID'
    assert eps[1].target('CID') == '/ipfs/CID'


def test_parse_endpoint_remote_requires_opt_in(monkeypatch):
    monkeypatch.delenv('AB_ALLOW_REMOTE', raising=False)
    with pytest.raises(ValueError):
        ab.parse_endpoints('remote=https://example.com,local=http://127.0.0.1:8080')


def test_parse_endpoint_rejects_bad_shapes(monkeypatch):
    monkeypatch.setenv('AB_ALLOW_REMOTE','1')
    bad = [
        'https://example.com',
        'a=http://127.0.0.1:1,a=http://127.0.0.1:2',
        'a=http://user:pass@example.com,b=http://127.0.0.1:2',
        'a=https://example.com/ipfs/{cid}?token=1,b=http://127.0.0.1:2',
        ','.join('e%d=http://127.0.0.1:%d' % (i, 1000+i) for i in range(7)),
    ]
    for value in bad:
        with pytest.raises(ValueError):
            ab.parse_endpoints(value)


def test_multi_endpoint_summary():
    def ok(ms):
        return dict(meta_sha='meta', image_sha='image', ms=ms)
    fail = dict(stage='image', error='timeout')
    samples = [
        {'base':ok(300), 'fast':ok(100), 'slow':ok(400)},
        {'base':ok(200), 'fast':fail, 'slow':ok(100)},
    ]
    result = ab.summarize(samples, ('base','fast','slow'))
    assert 'A' not in result and result['paths'] == {}
    assert result['endpoints']['fast']['success_pct'] == 50
    assert result['pairwise']['fast']['baseline_only'] == 1
    assert result['pairwise']['fast']['saved_p50_ms'] == 200
    assert result['pairwise']['slow']['baseline_wins'] == 1
    assert result['pairwise']['slow']['endpoint_wins'] == 1


def test_multi_endpoint_mismatch_without_baseline_success():
    def ok(sha):
        return dict(meta_sha='meta', image_sha=sha, ms=100)
    fail = dict(stage='meta', error='timeout')
    sample = {'base':fail, 'one':ok('one'), 'two':ok('two')}
    result = ab.summarize([sample], ('base','one','two'))
    assert result['mismatch'] == 1
    assert result['pairwise']['one']['mismatch'] == 0


def test_summary_counts_only_endpoints_with_attribution_headers():
    def ok(ms, **extra):
        return dict(meta_sha='meta', image_sha='image', meta_ms=10, ms=ms, **extra)
    samples = [
        {'blackbox':ok(300), 'acc':ok(100, meta_winner='cache', image_winner='bitswap', image_flight='join_warm')},
    ]
    result = ab.summarize(samples, ('blackbox','acc'))
    assert 'blackbox' not in result['paths']
    assert result['paths']['acc']['meta']['winner'] == {'cache':1}
    assert result['paths']['acc']['image']['winner'] == {'bitswap':1}
    assert result['paths']['acc']['image']['flight'] == {'join_warm':1}
    assert 'b_paths' in result
