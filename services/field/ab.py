"""Read-only paired Flap benchmark. Both arms use one event timestamp."""
import asyncio
from collections import Counter
import hashlib
import http.client
import json
import math
import os
import socket
from statistics import median
import time
from urllib.parse import urlsplit

import websockets

from types import SimpleNamespace
import service
import bsc
import fetchd
from settings import endpoint
from telemetry import emit


def root(ref):
    c = service.root(ref)
    if not c:
        raise ValueError('unsupported_ref')
    return c


def read(base, cid, deadline, meta, row):
    url = urlsplit(base)
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=max(.001, deadline-time.monotonic()))
    limit = (1 if meta else 32) << 20
    decode = not meta and os.getenv('AB_DECODE') == '1'
    data = bytearray()
    digest = hashlib.sha256()
    size = 0
    try:
        conn.request('GET', '/ipfs/'+cid, headers={'User-Agent':'ipfs-accelerator-ab/0.4'})
        with conn.getresponse() as res:
            for key in ('Winner','Flight','Bitswap'):
                value = res.getheader('X-Accelerator-'+key)
                if value:
                    row[row['stage']+'_'+key.lower()] = value[:32]
            if res.status != 200:
                raise ValueError('http_'+str(res.status))
            length = res.length
            if length is not None and length > limit:
                raise ValueError('too_large')
            while True:
                if time.monotonic() >= deadline:
                    raise TimeoutError
                chunk = res.read1(65536)
                if not chunk:
                    break
                size += len(chunk)
                if size > limit:
                    raise ValueError('too_large')
                digest.update(chunk)
                if meta or decode or len(data) < 256:
                    data.extend(chunk if meta or decode else chunk[:256])
            if not size or length is not None and size != length:
                raise ValueError('incomplete')
    finally:
        conn.close()
    codec, _, expected = fetchd.decode_cid(cid)
    if codec == 0x55 and digest.digest() != expected:
        raise ValueError('digest')
    row[row['stage']+'_sha'] = digest.hexdigest()
    if meta:
        obj = json.loads(data)
        return root(obj.get('image') if isinstance(obj, dict) else None)
    if not fetchd.looks_like_image(data):
        raise ValueError('image_format')
    if decode:
        import io
        from PIL import Image
        try:
            with Image.open(io.BytesIO(data), formats=['JPEG','PNG','WEBP','GIF']) as im:
                if im.width * im.height > 16000000:
                    raise ValueError('image_format')
                im.load()
                row['decoded'] = im.format
        except (OSError, Image.DecompressionBombError, SyntaxError, ValueError) as exc:
            raise ValueError('image_format') from exc
    row['bytes'] = size


def measure(base, cid, start, timeout):
    row = {'stage':'meta'}
    deadline = start + timeout
    try:
        image = read(base, cid, deadline, True, row)
        row['meta_ms'] = round((time.monotonic()-start)*1000, 2)
        row['stage'] = 'image'
        read(base, image, deadline, False, row)
        row['stage'] = 'done'
    except TimeoutError:
        row['error'] = 'timeout'
    except (json.JSONDecodeError, UnicodeError, RecursionError):
        row['error'] = 'invalid_metadata'
    except ValueError as exc:
        row['error'] = str(exc) if str(exc) in ('digest','incomplete','image_format','too_large','unsupported_ref') or str(exc).startswith('http_') else 'invalid_data'
    except (OSError, http.client.HTTPException) as exc:
        row['error'] = type(exc).__name__
    end = time.monotonic()
    if end >= deadline:
        row['error'] = 'timeout'
    row['ms'] = round((end-start)*1000, 2)
    return row


def summarize(pairs):
    def stats(rows):
        times = sorted(x['ms'] for x in rows if 'error' not in x)
        return dict(ok=len(times), success_pct=round(100*len(times)/len(rows), 2) if rows else None,
                    p50_ms=median(times) if times else None,
                    p95_ms=times[math.ceil(.95*len(times))-1] if times else None,
                    within_1s=sum(t <= 1000 for t in times),
                    errors=dict(Counter(x['stage']+':'+x['error'] for x in rows if 'error' in x)))
    counts = Counter(dict(a_only=0, b_only=0, failed_both=0, mismatch=0, a_wins=0, b_wins=0, ties=0))
    saved = []
    for a, b in pairs:
        if 'error' in a or 'error' in b:
            counts['failed_both' if 'error' in a and 'error' in b else 'a_only' if 'error' in b else 'b_only'] += 1
        elif any(a[k] != b[k] for k in ('meta_sha','image_sha')):
            counts['mismatch'] += 1
        else:
            delta = round(a['ms']-b['ms'], 2)
            saved.append(delta)
            counts['b_wins' if delta > 0 else 'a_wins' if delta < 0 else 'ties'] += 1
    paths = {}
    for stage in ('meta','image'):
        rows = [b for _,b in pairs if stage == 'meta' or 'meta_ms' in b]
        paths[stage] = {k: dict(Counter(b.get(stage+'_'+k,'unknown') for b in rows))
                        for k in ('winner','flight','bitswap')}
    return dict(b_paths=paths, tested=len(pairs), A=stats([a for a,b in pairs]), B=stats([b for a,b in pairs]),
                **counts, matched=len(saved), b_saved_p50_ms=round(median(saved),2) if saved else None)

class Benchmark(bsc.Feed):
    def __init__(self, bases, seconds, timeout):
        args = SimpleNamespace(bsc_wss=(bsc.ws_urls(os.environ['BSC_WSS']) or [''])[0])
        super().__init__('ab-flap', args, None, None, None, service.root)
        self.bases, self.seconds, self.timeout = bases, seconds, timeout
        self.ready = asyncio.Event()
        self.pairs, self.pending, self.seen = [], set(), set()
        self.counts = Counter()

    def connected(self):
        self.ready.set()
        emit('ab_subscribed', source='bsc_flap', seconds=self.seconds, timeout_s=self.timeout)

    def on_log(self, ev):
        start = time.monotonic()
        try:
            cand = bsc.flap_log(ev)
            if not cand:
                self.counts['ignored'] += 1
                return
            token = cand.token.lower()
            if token in self.seen:
                self.counts['duplicate'] += 1
                return
            self.seen.add(token)
            cid = root(cand.metadata_ref)
        except (TypeError, ValueError, OverflowError, AttributeError):
            self.counts['unsupported'] += 1
            return
        if len(self.pending) >= 4:
            self.counts['busy'] += 1
            return
        task = asyncio.create_task(self.pair(cid, start, len(self.seen)%2))
        self.pending.add(task)
        task.add_done_callback(self.pending.discard)

    async def pair(self, cid, start, reverse):
        order = self.bases[::-1] if reverse else self.bases
        results = await asyncio.gather(*(asyncio.to_thread(measure, base, cid, start, self.timeout)
                                         for base in order), return_exceptions=True)
        a, b = [r if isinstance(r, dict) else dict(stage='worker', error=type(r).__name__)
                for r in (results[::-1] if reverse else results)]
        self.pairs.append((a, b))
        emit('ab_pair', cid=cid, A=a, B=b)

    async def bench(self):
        job = asyncio.create_task(self.listen())
        ready = asyncio.create_task(self.ready.wait())
        ok = False
        try:
            await asyncio.wait([ready, job], timeout=25, return_when=asyncio.FIRST_COMPLETED)
            if self.ready.is_set():
                await asyncio.wait([job], timeout=self.seconds)
            if job.done():
                job.result()
            elif self.ready.is_set():
                ok = True
        except Exception as exc:
            emit('ab_feed_error','ERROR',reason=type(exc).__name__)
        finally:
            ready.cancel()
            job.cancel()
            await asyncio.gather(job, ready, return_exceptions=True)
            await asyncio.gather(*self.pending)
            result = summarize(self.pairs)
            emit('ab_summary', complete=ok, unique=len(self.seen), skipped=dict(self.counts), **result)
        return 0 if ok and self.pairs and not result['mismatch'] and (result['A']['ok'] or result['B']['ok']) else 1


def main():
    try:
        kubo = endpoint(os.environ['IPFS_GATEWAY'])
        a = endpoint(os.getenv('AB_BASELINE') or kubo)
        b = endpoint('http://127.0.0.1:'+os.environ['GATEWAY_PORT'])
        seconds, timeout = int(os.getenv('AB_SECONDS','120')), int(os.getenv('AB_TIMEOUT','5'))
        if not 1 <= seconds <= 3600 or not 1 <= timeout <= 60 or b in (a,kubo):
            raise ValueError()
        if not (bsc.ws_urls(os.environ['BSC_WSS']) or [''])[0].startswith('wss://'):
            raise ValueError()
        emit('ab_start', A=a, B=b, same_kubo_endpoint=a==kubo)
        for label, base in [('A',a),('B',b)]:
            addr = urlsplit(base)
            with socket.create_connection((addr.hostname,addr.port), timeout=3):
                pass
    except (ValueError,KeyError):
        emit('ab_config_error','ERROR',hint='check gateway endpoints, BSC_WSS, AB_SECONDS and AB_TIMEOUT')
        return 2
    except OSError:
        emit('ab_unreachable','ERROR',arm=label,hint='check Kubo, ENABLE_GATEWAY=1 and GATEWAY_PORT')
        return 2
    return asyncio.run(Benchmark((a,b),seconds,timeout).bench())


if __name__ == '__main__':
    raise SystemExit(main())
