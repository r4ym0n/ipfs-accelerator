"""Optional bounded shadow warmer. No user-supplied URLs or raw payload logs."""
import base64
import http.client
import json
import os
import queue
import threading
import time
import urllib.parse
from collections import Counter, OrderedDict

import probe
import watch
import wantsniff
import service
from telemetry import emit

PINATA_PEER = '/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4'
MAX_FALLBACK_BLOCK = 256 << 10

stats = Counter()
active_tracker = None


def env_int(name, default, low, high):
    try:
        return max(low, min(high, int(os.getenv(name, str(default)))))
    except ValueError:
        return default


def event(kind, **row):
    if kind in ('head', 'ad', 'page', 'page_error', 'error', 'gap'):
        stats[kind] += 1
    if kind == 'page' and row['mh']:
        tracker = active_tracker or default_tracker
        tracker.offer_page(row)


def idle():
    # Disk headroom is a safety valve tied to the field data volume. Outside
    # containers that volume may not exist at all (dev VMs, harnesses); a
    # missing path must not wedge probing forever, so only enforce the valve
    # when the path is present.
    data_path = os.environ.get('FIELD_IDLE_STATVFS_PATH') or os.environ.get('FIELD_DATA_PATH') or '/data'
    try:
        try:
            vfs = os.statvfs(data_path)
        except FileNotFoundError:
            vfs = None
        if vfs is not None and vfs.f_bavail * vfs.f_frsize < (2 << 30):
            return False
        port = int(os.environ.get('PORT') or os.environ.get('API_PORT', '18711'))
    except (OSError, ValueError):
        return False
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=1)
    try:
        conn.request('GET', '/health')
        r = conn.getresponse()
        return r.status == 200 and json.loads(r.read())['queue'] == 0
    except (OSError, ValueError, http.client.HTTPException):
        return False
    finally:
        conn.close()


class IdleGate:
    """Cache the local queue check briefly; idle is a safety valve, not a hot-path RPC."""

    def __init__(self, interval=.5):
        self.interval = interval
        self.checked_at = 0.0
        self.state = False
        self.lock = threading.Lock()

    def ready(self):
        now = time.monotonic()
        with self.lock:
            if now < self.checked_at:
                return self.state
            self.state = idle()
            self.checked_at = now + self.interval
            return self.state


class RateLimiter:
    def __init__(self, rate):
        self.rate = float(rate)
        self.capacity = max(1.0, self.rate)
        self.tokens = self.capacity
        self.updated = time.monotonic()
        self.cooldown_until = 0.0
        self.lock = threading.Lock()

    def acquire(self):
        while not watch.halt.is_set():
            with self.lock:
                now = time.monotonic()
                if now < self.cooldown_until:
                    wait = self.cooldown_until - now
                else:
                    self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
                    self.updated = now
                    if self.tokens >= 1:
                        self.tokens -= 1
                        return
                    wait = (1 - self.tokens) / self.rate
            watch.halt.wait(min(wait, .25))

    def backoff(self, seconds):
        with self.lock:
            self.cooldown_until = max(self.cooldown_until, time.monotonic() + seconds)
            self.tokens = 0.0
            self.updated = self.cooldown_until


class CandidateTracker:
    """Fresh-first, memory-bounded queue of every eligible sha2-256 entry multihash."""

    def __init__(self, maxsize=32768, seen_entries=100000):
        self.jobs = queue.PriorityQueue(maxsize=maxsize)
        self.seen_entries = seen_entries
        self.seen = OrderedDict()
        self.seq = 0
        self.lock = threading.Lock()

    def offer_page(self, row):
        scan_t = time.time()
        local = set()
        for index, mh in enumerate(row.get('mh') or []):
            if mh in local:
                continue
            local.add(mh)
            stats['entry_hashes'] += 1
            if len(mh) != 68 or not mh.startswith('1220'):
                stats['ineligible_mh'] += 1
                continue
            item = {
                'mh': mh,
                'ad': row.get('ad', ''),
                'page': row.get('page', 0),
                'depth': row.get('depth', 0),
                'index': index,
                'scan_t': scan_t,
            }
            for extra in ('validated', 'image', 'cid'):
                if row.get(extra):
                    item[extra] = row[extra]
            with self.lock:
                if mh in self.seen:
                    stats['entry_duplicates'] += 1
                    continue
                self.seen[mh] = None
                self.seen.move_to_end(mh)
                while len(self.seen) > self.seen_entries:
                    self.seen.popitem(last=False)
                self.seq += 1
                seq = self.seq
                try:
                    self.jobs.put_nowait((item['depth'], -scan_t, seq, item))
                    stats['probe_enqueued'] += 1
                except queue.Full:
                    self.seen.pop(mh, None)
                    stats['probe_queue_drop'] += 1
                    stats['queue_drop'] += 1

    def get(self, timeout):
        return self.jobs.get(timeout=timeout)[3]

    def requeue(self, item):
        with self.lock:
            self.seq += 1
            try:
                self.jobs.put_nowait((item['depth'], -item['scan_t'], self.seq, item))
                return True
            except queue.Full:
                return False

    def qsize(self):
        return self.jobs.qsize()


def new_tracker():
    return CandidateTracker(
        maxsize=env_int('INTAKE_IPNI_PROBE_QUEUE_ENTRIES', 32768, 128, 100000),
        seen_entries=env_int('INTAKE_IPNI_ENTRY_CACHE_ENTRIES', 100000, 1024, 1000000),
    )


def reset_tracker(tracker):
    global active_tracker
    active_tracker = tracker


default_tracker = CandidateTracker()


def image_result(state, _mh, size):
    stats['direct_image_' + state] += 1
    if state == 'written':
        stats['direct_image_bytes'] += size


def advertised_cid(kind, key):
    if kind in ('raw_token_ipfs', 'raw_image', 'raw_image_candidate'):
        return probe.rawcid(key)
    if kind in ('pb_token_ipfs', 'pb_image', 'pb_image_candidate'):
        return 'b' + base64.b32encode(bytes([1, 112]) + bytes.fromhex(key)).decode().lower().rstrip('=')
    raise ValueError('kind')


def write_metadata_block(api, cid, block):
    parsed = service.f.decode_cid(cid)
    codec = {service.f.CODEC_RAW: 'raw', service.f.CODEC_DAG_PB: 'dag-pb'}.get(parsed[0]) if parsed else None
    if not codec or len(block) > 4096 or not service.f.verify_block(parsed, block):
        return 'mismatch'
    body, headers = service.f.multipart_file(block, 'block')
    receipt = service.f.ipfs_api(api, 'block/put?cid-codec=' + codec + '&mhtype=sha2-256&pin=false',
                                 data=body, headers=headers, timeout=2)
    if not service.f.same_cid(json.loads(receipt).get('Key', ''), cid):
        return 'wrong_receipt'
    return 'written'


class MetadataSink:
    def __init__(self, api):
        self.api = api
        self.cids = []
        self.pending = []

    def offer(self, kind, mh, block):
        self.pending.append((kind, mh, block))

    def flush(self):
        pending, self.pending = self.pending, []
        for kind, mh, block in pending:
            try:
                cid = advertised_cid(kind, mh.hex())
                state = write_metadata_block(self.api, cid, block)
            except (OSError, ValueError, http.client.HTTPException):
                state = 'failed'
            stats['meta_block_' + state] += 1
            if state == 'written':
                self.cids.append(cid)


class Source(threading.Thread):
    """IPNI/DA input adapter. Probe results enter the same Signal admission boundary as other sources."""
    signal_sources = ('ipni',)
    source_spec = service.f.SourceSpec('ipni', 'da', (
        (service.f.KIND_METADATA, service.f.TRUST_SPECULATIVE),
        (service.f.KIND_IMAGE, service.f.TRUST_SPECULATIVE),
    ))

    def __init__(self, q, store):
        super().__init__(daemon=True, name='ipni-ads')
        self.q = q
        self.store = store
        self.last_error = ''

    def admit(self, kind, cid):
        ref = 'ipfs://' + cid
        sig = service.f.Signal('ipni', chain='ipni', kind=kind, trust=service.f.TRUST_SPECULATIVE, cid=cid,
                               image_ref=ref if kind == service.f.KIND_IMAGE else '',
                               metadata_ref=ref if kind == service.f.KIND_METADATA else '')
        result = self.store.admission(self.q, sig)
        stats['intake_' + result.reason] += 1
        if result.image_hint_offered:
            stats['image_task_offered'] += 1
        if result.metadata_hint_offered:
            stats['meta_task_offered'] += 1
        return result

    def run(self):
        try:
            run(self)
        except Exception as exc:  # noqa: BLE001
            self.last_error = type(exc).__name__ + ':' + str(exc)[:160]
            stats['source_error'] += 1


def bitswap_block(api, cid):
    try:
        data = service.f.ipfs_api(api, 'block/get?' + urllib.parse.urlencode({'arg': cid}), data=b'', timeout=2)
        return data if 0 < len(data) <= MAX_FALLBACK_BLOCK else b''
    except Exception:  # noqa: BLE001
        return b''


def connect_pinata(api):
    try:
        service.f.ipfs_api(api, 'swarm/connect?' + urllib.parse.urlencode({'arg': PINATA_PEER}), data=b'', timeout=3)
        stats['bitswap_peer_connect_ok'] += 1
    except Exception:  # noqa: BLE001
        stats['bitswap_peer_connect_failed'] += 1


def one(h, key, intake, images=None, fallback=None):
    sink = MetadataSink(os.environ['IPFS_API'])
    kwargs = {'metadata': sink}
    if images is not None:
        kwargs['images'] = images
    if fallback is not None:
        kwargs['fallback'] = fallback
    x = probe.test(h, key, 'field', time.time(), **kwargs)
    stats['checked'] += 1
    if x.get('transport') == 'bitswap_fallback':
        stats['bitswap_fallback_used'] += 1
        if x.get('verified'):
            stats['bitswap_fallback_verified'] += 1
    if x.get('status') in (401, 403):
        stats['blocked'] += 1
        watch.halt.set()
        return x
    if x.get('status') == 429:
        stats['rate_limited'] += 1
        return x
    if x.get('kind') in ('raw_image_candidate', 'pb_image_candidate'):
        stats['image_candidate'] += 1
        intake.admit(service.f.KIND_IMAGE, advertised_cid(x['kind'], key))
        return x
    if not x.get('verified'):
        return x
    try:
        meta = advertised_cid(x['kind'], key)
    except ValueError:
        return x
    if x['kind'] in ('raw_image', 'pb_image'):
        if images is None:
            intake.admit(service.f.KIND_IMAGE, meta)
        return x
    if not x.get('image'):
        return x
    intake.admit(service.f.KIND_IMAGE, x['image'])
    sink.flush()
    written = any(service.f.same_cid(meta, cid) for cid in sink.cids)
    if written:
        stats['meta_written'] += 1
    if not written:
        intake.admit(service.f.KIND_METADATA, meta)
    return x


def db_hit(intake, mh_hex, kind, image, images):
    meta = advertised_cid(kind, mh_hex)
    if kind in ('raw_image', 'pb_image'):
        # Unlike a probe hit, a store hit has no block bytes to write back,
        # so the admission is always needed regardless of the image worker.
        intake.admit(service.f.KIND_IMAGE, meta)
        return
    intake.admit(service.f.KIND_METADATA, meta)
    if image:
        intake.admit(service.f.KIND_IMAGE, image)


def probe_worker(index, tracker, intake, images, limiter, gate, fallback, store=None):
    h = http.client.HTTPSConnection('gateway-v3.pinata.cloud', timeout=3)
    try:
        while not watch.halt.is_set():
            if not gate.ready():
                stats['idle_wait'] += 1
                watch.halt.wait(.25)
                continue
            try:
                item = tracker.get(timeout=.5)
            except queue.Empty:
                continue
            if store is not None:
                try:
                    hit = store.lookup(bytes.fromhex(item['mh']))
                except Exception:  # noqa: BLE001
                    hit = None
                    stats['classify_db_error'] += 1
                if hit:
                    stats['classify_db_hit'] += 1
                    try:
                        db_hit(intake, item['mh'], hit[0], hit[1], images)
                    except Exception:  # noqa: BLE001
                        stats['classify_db_error'] += 1
                    continue
                stats['classify_db_miss'] += 1
            if item.get('validated'):
                # sniffer-validated rows already proved content shape by
                # fetching the block themselves: admit at speculative trust
                # without spending probe budget or adding validation latency.
                try:
                    if item['validated'] == 'pump_meta':
                        meta = item.get('cid') or probe.rawcid(item['mh'])
                        intake.admit(service.f.KIND_METADATA, meta)
                        if item.get('image'):
                            intake.admit(service.f.KIND_IMAGE, item['image'])
                        stats['wantsniff_validated_admitted'] += 1
                    elif item['validated'] == 'pump_image':
                        intake.admit(service.f.KIND_IMAGE, item.get('cid') or probe.rawcid(item['mh']))
                        stats['wantsniff_validated_admitted'] += 1
                except Exception:  # noqa: BLE001
                    stats['wantsniff_validated_error'] += 1
                continue
            limiter.acquire()
            if watch.halt.is_set():
                return
            if not gate.ready():
                if not tracker.requeue(item):
                    stats['probe_queue_drop'] += 1
                    stats['queue_drop'] += 1
                continue
            try:
                row = one(h, item['mh'], intake, images, fallback=fallback)
                if row.get('status') == 429:
                    limiter.backoff(60)
                if store is not None and row.get('verified'):
                    try:
                        store.record(bytes.fromhex(item['mh']), row.get('kind') or '', row.get('image') or '')
                    except Exception:  # noqa: BLE001
                        stats['classify_db_error'] += 1
            except Exception:  # noqa: BLE001
                stats['probe_worker_error'] += 1
                h.close()
                h = http.client.HTTPSConnection('gateway-v3.pinata.cloud', timeout=3)
    finally:
        h.close()


def run(source):
    images = None
    api = os.environ['IPFS_API']
    if os.getenv('ACQ_IPNI_IMAGE_WRITEBACK_ENABLED') == '1':
        from ad_images import ImageWorker
        images = ImageWorker(api, image_result)
    fallback = None
    if os.getenv('INTAKE_IPNI_BITSWAP_FALLBACK_ENABLED', '1') == '1':
        connect_pinata(api)
        fallback = lambda cid: bitswap_block(api, cid)
    store = None
    store_file = ''
    try:
        from ipni_store import ClassifyStore, store_path
        store_file = store_path()
        if store_file:
            store = ClassifyStore(store_file)
    except Exception:  # noqa: BLE001
        stats['classify_db_error'] += 1
        store = None
    watch.log = event
    tracker = new_tracker()
    reset_tracker(tracker)
    if wantsniff.enabled():
        wantsniff.Reader(tracker, stats).start()
    workers_n = env_int('INTAKE_IPNI_PROBE_WORKERS', 24, 1, 64)
    rate = env_int('INTAKE_IPNI_PROBE_RATE_PER_SEC', 32, 1, 100)
    limiter = RateLimiter(rate)
    gate = IdleGate()
    workers = [threading.Thread(target=probe_worker, args=(i, tracker, source, images, limiter, gate, fallback, store),
                                daemon=True, name='ipni-probe-' + str(i)) for i in range(workers_n)]
    for worker in workers:
        worker.start()
    try:
        while not watch.halt.is_set():
            observer = threading.Thread(target=watch.run, args=(300,), daemon=True)
            observer.start()
            next_report = time.monotonic() + 30
            while observer.is_alive() and not watch.halt.is_set():
                if time.monotonic() >= next_report:
                    row = dict(stats)
                    row.update(probe_queue=tracker.qsize(), probe_workers=workers_n,
                               probe_rate_per_sec=rate, backfill_ads=watch.backfill_depth())
                    emit('advertisements', **row)
                    next_report = time.monotonic() + 30
                watch.halt.wait(1)
            row = dict(stats)
            row.update(probe_queue=tracker.qsize(), probe_workers=workers_n,
                       probe_rate_per_sec=rate, backfill_ads=watch.backfill_depth())
            emit('advertisements', **row)
            watch.halt.wait(5)
    finally:
        if images is not None:
            images.close()
        if store is not None:
            store.close()
