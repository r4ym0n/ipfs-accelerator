"""Image-only sidecar for a trusted local Kubo gateway. No redirects or URL fetches."""
import concurrent.futures as cf
import hashlib
import http.client
import json
import sqlite3
import threading
import time
from collections import OrderedDict
from urllib.parse import urlsplit

if __package__:
    from . import fetchd as f
else:
    import fetchd as f


def root(ref):
    if not isinstance(ref, str) or len(ref) > 4096:
        return ''
    ref = ref.split('?', 1)[0].split('#', 1)[0]
    cid, path = f.split_ipfs_ref(ref)
    if path or not cid or len(cid) > 120:
        return ''
    parsed = f.decode_cid(cid)
    if not parsed or parsed[0] not in (f.CODEC_RAW, f.CODEC_DAG_PB):
        return ''
    return cid


def gateway_reader(gateway):
    u = urlsplit(gateway)
    if u.scheme != 'http' or u.hostname not in ('127.0.0.1', '::1') or u.path not in ('', '/'):
        raise ValueError('expected loopback Kubo gateway')

    def read(cid, limit, timeout):
        conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=timeout)
        try:
            conn.request('GET', '/ipfs/' + cid)
            response = conn.getresponse()
            size = response.length
            if response.status != 200 or (size is not None and size > limit):
                raise OSError('gateway response')
            data = response.read(limit + 1)
            if not data or len(data) > limit or size not in (None, len(data)):
                raise ValueError('invalid length')
            return data
        finally:
            conn.close()
    return read


class ImageRace:
    """One instance per node. Call offer() from a feed and resolve() from request workers."""
    def __init__(self, read, state, workers=12, speculative=2):
        self.read = read
        self.db = sqlite3.connect(state, check_same_thread=False)
        self.db.execute('CREATE TABLE IF NOT EXISTS verified_images(meta TEXT PRIMARY KEY, image TEXT, sha TEXT)')
        self.lock = threading.RLock()
        self.pool = cf.ThreadPoolExecutor(workers)
        self.background = cf.ThreadPoolExecutor(speculative)
        self.cap = speculative
        self.active = {}
        self.recent = OrderedDict()

    def close(self):
        self.pool.shutdown()
        self.background.shutdown()
        self.db.close()

    def _fetch(self, role, cid, timeout):
        limit = f.MAX_META_BYTES if role == 'meta' else f.MAX_IMAGE_BYTES
        data = self.read(cid, limit, timeout)
        parsed = f.decode_cid(cid)
        if not data or len(data) > limit or (parsed[0] == f.CODEC_RAW and not f.verify_block(parsed, data)):
            raise ValueError('invalid block')
        if role == 'meta':
            obj = json.loads(data)
            image = root(obj.get('image')) if isinstance(obj, dict) else ''
            if not image:
                raise ValueError('unsupported image')
            return image
        if not f.looks_like_image(data):
            raise ValueError('invalid image')
        return data, hashlib.sha256(data).hexdigest()

    def _start(self, role, cid, timeout, hint=False):
        key = (role, cid)
        with self.lock:
            now = time.monotonic()
            while self.recent and next(iter(self.recent.values()))[0] <= now:
                self.recent.popitem(last=False)
            if key in self.recent:
                return self.recent[key][1], 'ready'
            if key in self.active:
                future, speculative = self.active[key]
                return future, 'join_hint' if speculative else 'join_demand'
            if hint and sum(bg for _, bg in self.active.values()) >= self.cap:
                return None, 'busy'
            pool = self.background if hint else self.pool
            future = pool.submit(self._fetch, role, cid, timeout)
            self.active[key] = (future, hint)

            def done(task):
                with self.lock:
                    if self.active.get(key, (None,))[0] is not task:
                        return
                    del self.active[key]
                    if hint and not task.cancelled() and task.exception() is None:
                        self.recent[key] = (time.monotonic() + 3, task)
                        if len(self.recent) > 8:
                            self.recent.popitem(last=False)
            future.add_done_callback(done)
            return future, 'start'

    def offer(self, image):
        cid = root(image)
        if not cid:
            return 'invalid'
        return self._start('image', cid, 6.5, True)[1]

    def _get(self, role, cid, end):
        for attempt in range(2):
            left = end - time.monotonic()
            if left <= 0:
                raise TimeoutError
            task, mode = self._start(role, cid, left)
            try:
                value = task.result(timeout=max(0, end - time.monotonic()))
                if time.monotonic() > end:
                    raise TimeoutError
                return value, mode
            except Exception:
                if mode != 'join_hint' or attempt or not task.done() or time.monotonic() >= end:
                    raise
                with self.lock:
                    key = (role, cid)
                    if self.active.get(key, (None,))[0] is task:
                        del self.active[key]

    def resolve(self, metadata, timeout=10):
        end = time.monotonic() + timeout
        meta = root(metadata)
        if not meta:
            raise ValueError('unsupported metadata')
        with self.lock:
            row = self.db.execute('SELECT image,sha FROM verified_images WHERE meta=?', (meta,)).fetchone()
        if row:
            try:
                if root(row[0]) != row[0] or not row[0]:
                    raise ValueError('invalid index')
                (body, sha), mode = self._get('image', row[0], end)
                if sha == row[1]:
                    return row[0], body, 'index', mode
            except (OSError, ValueError, http.client.HTTPException):
                if time.monotonic() >= end:
                    raise
            with self.lock, self.db:
                self.db.execute('DELETE FROM verified_images WHERE meta=? AND image=? AND sha=?', (meta, *row))
        cid, _ = self._get('meta', meta, end)
        (body, sha), mode = self._get('image', cid, end)
        with self.lock, self.db:
            self.db.execute('INSERT OR IGNORE INTO verified_images VALUES (?,?,?)', (meta, cid, sha))
        if time.monotonic() > end:
            raise TimeoutError
        return cid, body, 'metadata', mode
