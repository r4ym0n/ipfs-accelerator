import json
import queue
import threading
from types import SimpleNamespace

import pytest

import bsc
import service
import fetchd_transport

f = service.f
META = 'QmZYmLms9sLo6GU6tcZAbBxQzffRPmzLarXwq3LPRftqGM'
IMG = 'QmUqe5qhMvMZkGBxRLLNX1fiQGDHn8rdfAPtipL9GbLXxz'
OTHER = 'QmdY2JwMcMLKGHF7ZwEXcMBqsaCzK3dJZSgrGnHYK12aeg'
TOKEN = '0x' + '1'*40


def candidate(meta=META, image=IMG, source='shrine-bnb'):
    return f.Candidate(source, 'bsc', TOKEN, TOKEN, '', metadata_ref=meta, image_ref=image)


@pytest.fixture
def setup(tmp_path):
    calls = queue.Queue()
    def send(path, api, cid, limit, timeout, source, **kwargs):
        calls.put((cid, limit, source))
        return f.FetchResult(200, b'', 1)
    store = service.FieldStore(str(tmp_path/'test.db'))
    store.speculative_hints = f.EarlyRoots('engine', 'api', send, source='platform')
    q = queue.Queue(2)
    yield store, q, bsc.Feed('bsc', None, q, store, service.root), calls
    store.db.close()


def test_dual_fields(setup):
    store, q, feed, calls = setup
    feed.admit(f.shrine_candidate(dict(type='new_launch', token=TOKEN, meta=META, image=IMG)))
    c = q.get_nowait()
    assert c.image_ref == 'ipfs://' + IMG and c.metadata_ref == 'ipfs://' + META
    assert calls.get(timeout=1) == (IMG, f.MAX_IMAGE_BYTES, 'platform')


@pytest.mark.parametrize('full', [True, False])
def test_late_hint(setup, full):
    store, q, feed, calls = setup
    feed.admit(candidate(image='', source='bsc-flap'))
    if full:
        q.put_nowait(None)
    feed.admit(candidate(meta='', source='fourmeme'))
    assert calls.get(timeout=1)[0] == IMG
    assert q.get_nowait().metadata_ref == 'ipfs://' + META
    assert q.qsize() == int(full)
    assert store.token_get('bsc', TOKEN) is None


@pytest.mark.parametrize('fail', [True, False])
def test_hint_before_metadata_finishes_without_binding(setup, fail):
    store, q, feed, calls = setup
    proc = f.Processor(SimpleNamespace(), store)
    results = []
    def metadata(c):
        results.append(calls.get(timeout=1)[0])
        if fail:
            raise TimeoutError()
        return OTHER
    proc.fetch_metadata = metadata
    proc.finish = lambda c, key, status, **kw: results.append(status)
    proc.process_cid_image = lambda c, key, cid, ref: results.append(cid) or True
    assert proc.process(candidate()) == (not fail)
    assert results == [IMG, 'failed' if fail else OTHER]


def test_paths_and_duplicates(setup, monkeypatch):
    store, q, feed, calls = setup
    monkeypatch.setenv('ENABLE_UNIXFS_PATHS', '1')
    def resolve(sock, target, body, *args):
        assert target == '/v1/resolve-path'
        ref = json.loads(body)['ref']
        child = {'ipfs://'+META+'/a%20b': IMG, 'ipfs://'+META+'/c': OTHER}[ref]
        return json.dumps(dict(Child=child, Directories=[META])).encode()
    monkeypatch.setattr(fetchd_transport, 'unix_post', resolve)
    hints = store.speculative_hints
    assert hints.offer(META+'/a b', meta=False)
    assert calls.get(timeout=1)[0] == IMG
    assert not hints.offer('https://example.invalid/ipfs/'+META+'/a%20b', meta=False)
    assert hints.offer(META+'/c', meta=False)
    assert calls.get(timeout=1)[0] == OTHER
    assert not hints.offer(META+'/%2f', meta=False)


def test_shrine_image_first_is_not_a_binding(setup):
    store, q, feed, calls = setup
    event = dict(type='new_launch', token=TOKEN, image=IMG)
    assert f.shrine_candidate(event) is None
    feed.admit(f.shrine_candidate(event, allow_hint=True))
    assert calls.get(timeout=1)[0] == IMG
    assert q.empty()
    feed.admit(candidate(image='', source='bsc-flap'))
    assert q.get_nowait().metadata_ref == 'ipfs://' + META


def test_solana_hint_only_then_dual(setup, monkeypatch):
    store, q, feed, calls = setup
    mint = 'A'*32
    class WS:
        async def __aenter__(self):
            return self
        async def __aexit__(self, *args):
            pass
        async def send(self, msg):
            pass
        async def __aiter__(self):
            yield json.dumps(dict(mint=mint, image=OTHER, txType='sell'))
            yield json.dumps(dict(data=dict(mint=mint, imageUri=IMG, txType='create')))
            assert calls.get(timeout=1)[0] == IMG
            assert q.empty()
            yield json.dumps(dict(mint=mint, image_uri=IMG, uri=META))
    async def skip_delay(*args):
        pass
    monkeypatch.setattr(service.websockets, 'connect', lambda *a, **kw: WS())
    monkeypatch.setattr(service.asyncio, 'sleep', skip_delay)
    service.asyncio.run(service.Source(q, store, 'unused').listen())
    assert q.get_nowait().image_ref == 'ipfs://' + IMG
    assert calls.empty()


def test_bound_fail_retry_and_success_cache(monkeypatch):
    monkeypatch.setenv('ENABLE_UNIXFS_PATHS', '1')
    pending = []
    monkeypatch.setattr(threading.Thread, 'start', lambda thread: pending.append(thread))
    def fail(*a, **kw):
        raise TimeoutError()
    hints = f.EarlyRoots('engine', 'api', fail, source='platform')
    for ref in [IMG, OTHER, META, META+'/a']:
        assert hints.offer(ref, meta=False)
    assert not hints.offer(META+'/b', meta=False)
    assert not hints.offer(IMG, meta=False)
    pending.pop(0).run()
    hints.send = lambda *a, **kw: f.FetchResult(200, b'', 1)
    assert hints.offer(IMG, meta=False)
    pending.pop().run()
    assert not hints.offer('ipfs://'+IMG, meta=False)
    assert hints.offer(META+'/b', meta=False)


def test_unix_task_receipt_before_metadata(tmp_path, setup):
    import http.server
    import socketserver
    import time
    store, q, feed, calls = setup
    sock = str(tmp_path/'hint.sock')
    times = {}
    posted = []
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            times['task'] = time.monotonic_ns()
            posted.append((self.path, json.loads(self.rfile.read(int(self.headers['Content-Length'])))))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(dict(cid=IMG, blocks=1, root_peer='fixture')).encode())
        def log_message(self, *args):
            pass
    done = threading.Event()
    def send(*a, **kw):
        result = f.direct_warm(*a, **kw)
        times['ack'] = time.monotonic_ns()
        done.set()
        return result
    store.speculative_hints = f.EarlyRoots(sock, 'api', send, source='platform')
    with socketserver.UnixStreamServer(sock, Handler) as server:
        server.timeout = 2
        worker = threading.Thread(target=server.handle_request)
        worker.start()
        times['hint'] = time.monotonic_ns()
        feed.admit(candidate())
        received = done.wait(2)
        times['metadata_release'] = time.monotonic_ns()
        worker.join(3)
        assert received
    assert posted == [('/v1/tasks', dict(cid=IMG, kind='image', source='platform', priority='speculative'))]
    assert times['hint'] < times['task'] < times['ack'] < times['metadata_release']
