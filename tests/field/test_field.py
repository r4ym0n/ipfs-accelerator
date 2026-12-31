import hashlib
import json
from collections import Counter
import threading
import time

import service
import fetchd_transport
import ads

CID = 'QmZYmLms9sLo6GU6tcZAbBxQzffRPmzLarXwq3LPRftqGM'
IMAGE = 'QmUqe5qhMvMZkGBxRLLNX1fiQGDHn8rdfAPtipL9GbLXxz'
MINT = '5tKKkQdqm17ZhqxDpXhgEymmhN3LagNnx15jK4qfpump'


class HintSink:
    def __init__(self):
        self.calls = []

    def offer(self, ref, meta=True, source=None):
        self.calls.append((ref, meta))
        return True


def make_intake(tmp_path, hints):
    import queue
    store = service.f.Store(str(tmp_path/'state.sqlite'))
    store.speculative_hints = hints
    src = ads.Source(queue.Queue(), store)
    service.f.register_sources([src])
    return src


def metadata_fixture():
    block = b'{"name":"fixture","symbol":"fix","image":"ipfs://'+IMAGE.encode()+b'"}'
    mh = b'\x12\x20'+hashlib.sha256(block).digest()
    return block, mh, ads.probe.rawcid(mh.hex())


def test_ingress():
    assert service.parse({'data':{'mint':MINT,'uri':'ipfs://'+CID}}) == (MINT,CID)
    assert service.parse({'mint':MINT,'uri':'https://example.com/metadata'}) == (MINT,'')
    assert service.parse({'mint':MINT,'uri':'ipfs://'+CID+'/path'}) == (MINT,'')
    assert service.parse({'mint':MINT,'txType':'buy'}) is None
    assert service.parse({'mint':{},'uri':None}) is None


def test_only_verified_candidates(monkeypatch, tmp_path):
    monkeypatch.setenv('IPFS_API','unix:///run/acc/kubo.sock')
    x = dict(kind='pb_token_ipfs',image=CID)
    monkeypatch.setattr(ads.probe,'test',lambda *a,**kw:x)
    mh = '1220'+service.f.decode_cid(CID)[2].hex()
    hints = HintSink()
    src = make_intake(tmp_path,hints)
    ads.one(None,mh,src)
    assert not hints.calls
    x['verified'] = True
    ads.one(None,mh,src)
    assert hints.calls and hints.calls[0] == ('ipfs://'+CID,False)


def test_verified_image_warm_overlaps_metadata(monkeypatch,tmp_path):
    monkeypatch.setenv('IPFS_API','unix:///run/acc/kubo.sock')
    image_started = threading.Event()
    release_image = threading.Event()
    calls = []
    def send(*a, **kwargs):
        cid = a[2]
        calls.append(cid)
        if service.f.same_cid(cid, IMAGE):
            image_started.set()
            release_image.wait(1)
        else:
            assert image_started.wait(1)
            release_image.set()
    monkeypatch.setattr(service.f,'direct_warm',send)
    monkeypatch.setattr(ads.probe,'test',lambda *a,**kw:dict(kind='pb_token_ipfs',image=IMAGE,verified=True))
    hints = service.f.EarlyRoots('engine','api',send=send,source='ipni')
    src = make_intake(tmp_path,hints)
    mh = '1220'+service.f.decode_cid(CID)[2].hex()
    try:
        ads.one(None,mh,src)
    finally:
        release_image.set()
    deadline = time.monotonic() + 1
    while len(calls) < 2 and time.monotonic() < deadline:
        time.sleep(.005)
    assert any(service.f.same_cid(x, IMAGE) for x in calls)
    assert any(service.f.same_cid(x, CID) for x in calls)


def test_verified_metadata_block_written_without_engine_meta(monkeypatch,tmp_path):
    block,mh,meta = metadata_fixture()
    posts = []
    def put(api, path, data, headers, timeout):
        posts.append((path, data, timeout))
        return json.dumps({'Key':meta}).encode()
    monkeypatch.setattr(service.f, 'ipfs_api', put)
    monkeypatch.setenv('IPFS_API','unix:///run/acc/kubo.sock')
    def check(*a, **kw):
        kw['metadata'].offer('raw_token_ipfs', mh, block)
        return dict(kind='raw_token_ipfs',image=IMAGE,verified=True)
    monkeypatch.setattr(ads.probe,'test',check)
    hints = HintSink()
    src = make_intake(tmp_path,hints)
    ads.one(None,mh.hex(),src)
    assert len(posts)==1 and 'cid-codec=raw' in posts[0][0] and 'pin=false' in posts[0][0]
    assert block in posts[0][1]
    assert hints.calls == [('ipfs://'+IMAGE,False)]


def test_image_offer_precedes_metadata_write(monkeypatch,tmp_path):
    block,mh,meta = metadata_fixture()
    order = []
    def put(api, path, data, headers, timeout):
        order.append('write')
        return json.dumps({'Key':meta}).encode()
    class OrderedHints:
        def offer(self, ref, meta=False, source=None):
            order.append('image' if not meta else 'metadata')
            return True
    monkeypatch.setattr(service.f, 'ipfs_api', put)
    monkeypatch.setenv('IPFS_API','unix:///run/acc/kubo.sock')
    def check(*a, **kw):
        kw['metadata'].offer('raw_token_ipfs', mh, block)
        return dict(kind='raw_token_ipfs',image=IMAGE,verified=True)
    monkeypatch.setattr(ads.probe,'test',check)
    src = make_intake(tmp_path,OrderedHints())
    ads.one(None,mh.hex(),src)
    assert order == ['image','write']


def test_ipni_metadata_write_miss_uses_unified_admission(monkeypatch,tmp_path):
    ads.stats.clear()
    block,mh,meta = metadata_fixture()
    monkeypatch.setattr(service.f, 'ipfs_api', lambda *a, **kw: json.dumps({'Key': CID}).encode())
    monkeypatch.setenv('IPFS_API', 'unix:///run/acc/kubo.sock')
    def check(*a, **kw):
        kw['metadata'].offer('raw_token_ipfs', mh, block)
        return dict(kind='raw_token_ipfs', image=IMAGE, verified=True)
    monkeypatch.setattr(ads.probe, 'test', check)
    hints = HintSink()
    src = make_intake(tmp_path,hints)
    ads.one(None,mh.hex(),src)
    assert hints.calls == [('ipfs://'+IMAGE,False),('ipfs://'+meta,True)]
    assert ads.stats['intake_unbound_speculative'] == 2
    assert ads.stats['meta_task_offered'] == 1


def test_ipni_verified_image_root_enters_unified_admission(monkeypatch,tmp_path):
    ads.stats.clear()
    key = '1220' + hashlib.sha256(b'image fixture').hexdigest()
    cid = ads.probe.rawcid(key)
    monkeypatch.setenv('IPFS_API', 'unix:///run/acc/kubo.sock')
    monkeypatch.setattr(ads.probe, 'test', lambda *a, **kw: dict(kind='raw_image', verified=True))
    hints = HintSink()
    src = make_intake(tmp_path,hints)
    ads.one(None,key,src)
    assert hints.calls == [('ipfs://'+cid,False)]
    assert ads.stats['intake_unbound_speculative'] == 1


def test_ipni_unverified_image_prefix_enters_speculative_admission(monkeypatch,tmp_path):
    ads.stats.clear()
    key = '1220' + hashlib.sha256(b'image fixture').hexdigest()
    cid = ads.probe.rawcid(key)
    monkeypatch.setenv('IPFS_API', 'unix:///run/acc/kubo.sock')
    monkeypatch.setattr(ads.probe, 'test', lambda *a, **kw: dict(kind='raw_image_candidate'))
    hints = HintSink()
    src = make_intake(tmp_path,hints)
    ads.one(None,key,src)
    assert hints.calls == [('ipfs://'+cid,False)]
    assert ads.stats['image_candidate'] == 1


def test_ipni_raw_candidate_still_admitted_when_writeback_enabled(monkeypatch,tmp_path):
    ads.stats.clear()
    key = '1220' + hashlib.sha256(b'image fixture').hexdigest()
    cid = ads.probe.rawcid(key)
    monkeypatch.setenv('IPFS_API', 'unix:///run/acc/kubo.sock')
    monkeypatch.setattr(ads.probe, 'test', lambda *a, **kw: dict(kind='raw_image_candidate'))
    hints = HintSink()
    src = make_intake(tmp_path,hints)
    ads.one(None,key,src,images=object())
    assert hints.calls == [('ipfs://'+cid,False)]
    assert ads.stats['image_candidate'] == 1


def test_probe_image_prefix_kind_handles_truncated_unixfs_data():
    png = b'\x89PNG\r\n\x1a\n' + b'x' * 32
    assert ads.probe.image_prefix_kind(png) == 'raw'
    def varint(n):
        out = b''
        while True:
            byte = n & 0x7f
            n >>= 7
            out += bytes([byte | (0x80 if n else 0)])
            if not n:
                return out
    unixfs = b'\x08\x02' + b'\x12' + varint(len(png)) + png + b'\x18' + varint(len(png))
    block = b'\x0a' + varint(len(unixfs)) + unixfs
    assert ads.probe.image_prefix_kind(block) == 'pb'
    assert ads.probe.image_prefix_kind(block[:20]) == 'pb'
    link = b'\x12' + varint(34) + b'\x01\x55\x12\x20' + b'0' * 32
    linked_first = link + b'\x0a' + varint(len(unixfs)) + unixfs
    assert ads.probe.image_prefix_kind(linked_first) == 'pb'
    assert ads.probe.image_prefix_kind(b'not an image') == ''


def test_ipni_tracker_dedupes_and_prefers_fresh_pages(monkeypatch):
    ads.stats.clear()
    tracker = ads.CandidateTracker(maxsize=8, seen_entries=16)
    times = iter((100.0, 200.0))
    monkeypatch.setattr(ads.time, 'time', lambda: next(times))
    old = '1220' + ('%064x' % 1)
    new = '1220' + ('%064x' % 2)
    tracker.offer_page({'mh': [old], 'ad': 'a', 'page': 0})
    tracker.offer_page({'mh': [new, old], 'ad': 'b', 'page': 0})
    assert tracker.get(0)['mh'] == new
    assert tracker.get(0)['mh'] == old
    assert ads.stats['entry_duplicates'] == 1
    assert ads.stats['probe_enqueued'] == 2


def test_ipni_backfill_tuning_does_not_shrink_steady_walk(monkeypatch):
    monkeypatch.setenv('INTAKE_IPNI_BACKFILL_ADS', '3')
    assert ads.watch.scan_limit(True) == 3
    assert ads.watch.scan_limit(False) == 8


def test_ipni_tracker_full_queue_drop_can_be_offered_again():
    ads.stats.clear()
    tracker = ads.CandidateTracker(maxsize=1, seen_entries=16)
    first = '1220' + ('%064x' % 5)
    retry = '1220' + ('%064x' % 6)
    tracker.offer_page({'mh': [first], 'ad': 'a', 'page': 0})
    tracker.offer_page({'mh': [retry], 'ad': 'a', 'page': 0})
    assert ads.stats['probe_queue_drop'] == 1
    assert retry not in tracker.seen
    assert tracker.get(0)['mh'] == first
    tracker.offer_page({'mh': [retry], 'ad': 'a', 'page': 0})
    assert tracker.get(0)['mh'] == retry


def test_ipni_tracker_prefers_shallower_ad_over_scan_order(monkeypatch):
    tracker = ads.CandidateTracker(maxsize=8, seen_entries=16)
    times = iter((100.0, 200.0))
    monkeypatch.setattr(ads.time, 'time', lambda: next(times))
    backlog = '1220' + ('%064x' % 3)
    fresh = '1220' + ('%064x' % 4)
    tracker.offer_page({'mh': [backlog], 'ad': 'old', 'page': 0, 'depth': 1})
    tracker.offer_page({'mh': [fresh], 'ad': 'new', 'page': 0, 'depth': 0})
    assert tracker.get(0)['mh'] == fresh
    assert tracker.get(0)['mh'] == backlog


def test_ipni_probe_rechecks_idle_gate_after_rate_limiter(monkeypatch):
    tracker = ads.CandidateTracker(maxsize=4, seen_entries=16)
    mh = '1220' + ('%064x' % 7)
    tracker.offer_page({'mh': [mh], 'ad': 'a', 'page': 0})
    calls = []
    acquired = threading.Event()

    class Gate:
        ok = True
        def ready(self):
            return self.ok

    class Limiter:
        def __init__(self, gate):
            self.gate = gate
        def acquire(self):
            self.gate.ok = False
            acquired.set()

    gate = Gate()
    monkeypatch.setattr(ads, 'one', lambda *args, **kwargs: calls.append(args))
    ads.watch.halt.clear()
    worker = threading.Thread(
        target=ads.probe_worker,
        args=(0, tracker, None, None, Limiter(gate), gate, None),
        daemon=True,
    )
    worker.start()
    assert acquired.wait(1)
    ads.watch.halt.set()
    worker.join(1)
    ads.watch.halt.clear()
    assert not calls
    assert tracker.qsize() == 1


def test_ipni_probe_uses_bitswap_fallback_for_gateway_404():
    block, mh, cid = metadata_fixture()
    key = mh.hex()

    class Response:
        status = 404

    class Conn:
        def request(self, *args, **kwargs):
            pass
        def getresponse(self):
            return Response()
        def close(self):
            pass

    row = ads.probe.test(Conn(), key, 'test', 1, fallback=lambda got: block if got == cid else b'')
    assert row['status'] == 404
    assert row['transport'] == 'bitswap_fallback'
    assert row['verified'] and row['kind'] == 'raw_token_ipfs'
    assert row['image'] == IMAGE


def test_ipni_source_spec_is_registered_shape():
    src = ads.Source(None, None)
    assert src.name == 'ipni-ads'
    assert src.source_spec.transport == 'da'
    assert src.signal_sources == ('ipni',)
    assert not src.source_spec.binds_tokens
    assert (service.f.KIND_IMAGE, service.f.TRUST_SPECULATIVE) in src.source_spec.signals
    assert (service.f.KIND_METADATA, service.f.TRUST_SPECULATIVE) in src.source_spec.signals


def test_ipni_source_factory_follows_enable_ads(monkeypatch):
    monkeypatch.setenv('INTAKE_IPNI_ENABLED', '0')
    assert service.ipni_sources(None, None, None) == []
    monkeypatch.setenv('INTAKE_IPNI_ENABLED', '1')
    rows = service.ipni_sources(None, None, None)
    assert len(rows) == 1 and rows[0].name == 'ipni-ads'


def test_want_source_factory_follows_enable_flag(monkeypatch):
    class Args:
        accelerator_socket = 'engine.sock'
    monkeypatch.setenv('ENABLE_FEED', '1')
    monkeypatch.setenv('INTAKE_WANTFEED_ENABLED', '0')
    assert service.want_sources(Args(), None, None) == []
    monkeypatch.setenv('INTAKE_WANTFEED_ENABLED', '1')
    rows = service.want_sources(Args(), None, None)
    assert len(rows) == 1 and rows[0].name == 'want-have'
    monkeypatch.setenv('ENABLE_FEED', '0')
    assert service.want_sources(Args(), None, None) == []


def test_ad_receipt_uses_speculative_task(monkeypatch):
    import json
    def capture(path, target, data, headers, timeout, limit):
        assert target == '/v1/tasks'
        assert json.loads(data) == dict(cid=CID, kind='metadata', source='ipni', priority='speculative')
        return json.dumps(dict(cid=CID, blocks=1, root_peer='peer')).encode()
    monkeypatch.setattr(fetchd_transport, 'unix_post', capture)
    assert service.f.direct_warm('socket','api', CID, service.f.MAX_META_BYTES, 6,'ipni').via == 'direct'



def test_chain_and_retry_tasks(monkeypatch):
    import json
    requests=[]
    def capture(path,target,data,*args):
        assert target=='/v1/tasks'
        requests.append(json.loads(data))
        return json.dumps(dict(cid=CID,blocks=1,root_peer='peer')).encode()
    monkeypatch.setattr(fetchd_transport,'unix_post',capture)
    for src,priority in [('bsc','confirmed'),('solana','confirmed'),('retry','background')]:
        service.f.direct_warm('socket','api',CID,service.f.MAX_IMAGE_BYTES,6,src)
        assert requests[-1]==dict(cid=CID,kind='image',source=src,priority=priority)
    service.f.direct_warm('socket','api',CID,service.f.MAX_IMAGE_BYTES,6,'platform',kind='unknown')
    assert requests[-1]==dict(cid=CID,kind='unknown',source='platform',priority='speculative')


def test_ipni_checkpoint_roundtrip(tmp_path, monkeypatch):
    key = 'baguqeera' + 'a' * 52
    path = str(tmp_path / 'checkpoint.json')
    assert ads.watch.load_checkpoint(path) == ''
    ads.watch.save_checkpoint(path, key)
    assert ads.watch.load_checkpoint(path) == key
    ads.watch.save_checkpoint(path, 'not-an-ad-key')
    assert ads.watch.load_checkpoint(path) == key
    ads.watch.save_checkpoint('', key)
    monkeypatch.setenv('INTAKE_IPNI_CHECKPOINT_FILE', '')
    assert ads.watch.checkpoint_file() == ''


class _HaltOnce:
    def __init__(self):
        self.state = False

    def is_set(self):
        return self.state

    def wait(self, _seconds):
        self.state = True
        return True


def _fake_chain(keys):
    chain = {}
    for index, key in enumerate(keys):
        chain[key] = {
            'Provider': ads.watch.peer,
            'PreviousID': {'/': keys[index + 1]} if index + 1 < len(keys) else {},
            'IsRm': True,
            'Entries': {'/': keys[-1]},
            'ContextID': {'/': {'bytes': ''}},
            'Metadata': {'/': {'bytes': ''}},
        }
    return chain


def test_ipni_checkpoint_bounds_walk_and_advances(tmp_path, monkeypatch):
    keys = ['baguqeera' + c * 52 for c in 'abcdefghij']
    chain = _fake_chain(keys)

    def fake_get(key):
        if key == 'head':
            return {'head': {'/': keys[0]}}, 10
        return chain[key], 10

    path = str(tmp_path / 'checkpoint.json')
    monkeypatch.setenv('INTAKE_IPNI_CHECKPOINT_FILE', path)
    monkeypatch.setattr(ads.watch, 'get', fake_get)

    scanned = []
    real_log = ads.watch.log

    def spy(kind, **row):
        if kind == 'ad':
            scanned.append(row['key'])

    monkeypatch.setattr(ads.watch, 'log', spy)
    try:
        monkeypatch.setattr(ads.watch, 'halt', _HaltOnce())
        ads.watch.run(60)
        assert scanned == keys
        assert ads.watch.load_checkpoint(path) == keys[1]

        scanned.clear()
        monkeypatch.setattr(ads.watch, 'halt', _HaltOnce())
        ads.watch.run(60)
        assert scanned == [keys[0]]
        assert ads.watch.load_checkpoint(path) == keys[0]
    finally:
        monkeypatch.setattr(ads.watch, 'log', real_log)


def test_ipni_checkpoint_first_run_deep_backfill(tmp_path, monkeypatch):
    keys = ['baguqeera' + c * 52 for c in 'abcdefghij']
    chain = _fake_chain(keys)

    def fake_get(key):
        if key == 'head':
            return {'head': {'/': keys[0]}}, 10
        return chain[key], 10

    monkeypatch.setenv('INTAKE_IPNI_CHECKPOINT_FILE', str(tmp_path / 'missing.json'))
    monkeypatch.setenv('INTAKE_IPNI_BACKFILL_ADS', '4')
    monkeypatch.setattr(ads.watch, 'get', fake_get)

    scanned = []
    real_log = ads.watch.log

    def spy(kind, **row):
        if kind == 'ad':
            scanned.append(row['key'])

    monkeypatch.setattr(ads.watch, 'log', spy)
    try:
        monkeypatch.setattr(ads.watch, 'halt', _HaltOnce())
        ads.watch.run(60)
        assert scanned == keys[:4]
    finally:
        monkeypatch.setattr(ads.watch, 'log', real_log)


def test_ipni_classify_store_roundtrip_and_eviction(tmp_path):
    from ipni_store import ClassifyStore
    path = str(tmp_path / 'classify.db')
    store = ClassifyStore(path, cap=4)
    mh = bytes.fromhex('1220' + '%064x' % 1)
    assert store.lookup(mh) is None
    store.record(mh, 'raw_token_ipfs', 'bafkreiimage')
    assert store.lookup(mh) == ('raw_token_ipfs', 'bafkreiimage')
    store.record(mh, 'other', '')
    assert store.lookup(mh) == ('raw_token_ipfs', 'bafkreiimage')
    store.flush()
    for index in range(2, 8):
        store.record(bytes.fromhex('1220' + '%064x' % index), 'pb_image')
    store.flush()
    store.pending_evict = 512
    store.record(bytes.fromhex('1220' + '%064x' % 9), 'pb_image')
    store.flush()
    rows = store.db.execute('SELECT COUNT(*) FROM entries').fetchone()[0]
    assert rows <= 4
    store.close()
    reopened = ClassifyStore(path, cap=4)
    assert reopened.lookup(bytes.fromhex('1220' + '%064x' % 9)) is not None
    reopened.close()


def test_ipni_db_hit_admits_metadata_and_image():
    admitted = []

    class Intake:
        def admit(self, kind, cid):
            admitted.append((kind, cid))

    mh = '1220' + '%064x' % 7
    ads.db_hit(Intake(), mh, 'raw_token_ipfs', 'bafkreiimage', None)
    kinds = [kind for kind, _cid in admitted]
    assert service.f.KIND_METADATA in kinds
    assert ('image', 'bafkreiimage') in admitted or (service.f.KIND_IMAGE, 'bafkreiimage') in admitted

    admitted.clear()
    ads.db_hit(Intake(), mh, 'raw_image', '', None)
    assert admitted == [(service.f.KIND_IMAGE, ads.probe.rawcid(mh))]


def test_wantsniff_feed_offers_eligible_rows_at_higher_priority():
    import wantsniff
    import threading
    ads.stats.clear()
    stats = Counter()
    tracker = ads.CandidateTracker(maxsize=8, seen_entries=16)
    entry = '1220' + ('%064x' % 7)
    want = '1220' + ('%064x' % 8)
    tracker.offer_page({'mh': [entry], 'ad': 'a', 'page': 0})
    rows = [
        json.dumps({'type': 'want', 'mh': want}),
        json.dumps({'type': 'want', 'mh': 'zz'}),
        json.dumps({'type': 'peer', 'mh': '1220' + ('%064x' % 9)}),
        'not json',
    ]
    wantsniff.feed_lines(rows, tracker, stats, threading.Event())
    first = tracker.get(0)
    assert first['mh'] == want
    assert first['depth'] == -1
    assert tracker.get(0)['mh'] == entry
    assert stats['wantsniff_offered'] == 1
    assert stats['wantsniff_ineligible'] == 1
    assert stats['wantsniff_bad_line'] == 1


def test_wantsniff_enabled_default_and_override(monkeypatch):
    import wantsniff
    monkeypatch.delenv('INTAKE_WANTSNIFF_ENABLED', raising=False)
    assert wantsniff.enabled()
    monkeypatch.setenv('INTAKE_WANTSNIFF_ENABLED', '0')
    assert not wantsniff.enabled()


def test_wantsniff_validated_rows_offered_with_passthrough():
    class T:
        def __init__(self):
            self.pages = []
        def offer_page(self, row):
            self.pages.append(row)

    import threading
    tracker = T()
    stats = Counter()
    lines = [
        json.dumps({'type': 'pump_meta', 'mh': '1220' + 'ab' * 32, 'cid': 'bafkreiabc',
                    'image': 'bafkreiimg', 'peer': 'p1'}),
        json.dumps({'type': 'pump_image', 'mh': '1220' + 'cd' * 32, 'cid': 'bafkreixyz'}),
        json.dumps({'type': 'pump_meta', 'mh': 'bad'}),
        json.dumps({'type': 'want', 'mh': '1220' + 'ef' * 32}),
    ]
    import wantsniff as ws_mod
    ws_mod.feed_lines(iter(lines), tracker, stats, threading.Event())
    assert stats['wantsniff_validated_offered'] == 2
    assert stats['wantsniff_offered'] == 1
    meta = tracker.pages[0]
    assert meta['validated'] == 'pump_meta'
    assert meta['image'] == 'bafkreiimg'
    assert meta['cid'] == 'bafkreiabc'
    img = tracker.pages[1]
    assert img['validated'] == 'pump_image'
    assert 'image' not in img


def test_tracker_passthrough_validated_fields():
    import ads
    tracker = ads.new_tracker()
    ads.reset_tracker(tracker)
    mh = '1220' + 'ab' * 32
    tracker.offer_page({'mh': [mh], 'ad': 'wantsniff', 'page': 0, 'depth': -1,
                        'validated': 'pump_meta', 'image': 'bafkreiimg', 'cid': 'bafkreiabc'})
    item = tracker.get(timeout=1)
    assert item['validated'] == 'pump_meta'
    assert item['image'] == 'bafkreiimg'
    assert item['cid'] == 'bafkreiabc'
