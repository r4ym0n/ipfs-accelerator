"""Read-only paired/multi-endpoint Flap benchmark using one event timestamp."""
import asyncio
from collections import Counter
from dataclasses import dataclass
import hashlib
import http.client
import ipaddress
import json
import math
import os
import re
import socket
from statistics import median
import time
from urllib.parse import urlsplit

import websockets

from types import SimpleNamespace
import service
import bsc
import fetchd
from settings import docker0_ipv4, endpoint as local_endpoint
from telemetry import emit


NAME_RE = r'[a-z0-9][a-z0-9_-]{0,31}'


@dataclass(frozen=True)
class Endpoint:
    name: str
    scheme: str
    host: str
    port: int | None
    template: str
    display: str

    def target(self, cid):
        return self.template.replace('{cid}', cid)


def root(ref):
    c = service.root(ref)
    if not c:
        raise ValueError('unsupported_ref')
    return c


def local_host(host):
    if host == 'localhost':
        return True
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return False
    if addr.is_loopback:
        return True
    if not addr.is_private or os.getenv('KUBO_ALLOW_DOCKER0', os.getenv('IPFS_ALLOW_DOCKER0')) != '1':
        return False
    try:
        return addr == ipaddress.ip_address(docker0_ipv4())
    except (OSError, ValueError):
        return False


def make_endpoint(name, raw):
    name = name.strip().lower()
    raw = raw.strip()
    if not re.fullmatch(NAME_RE, name) or not raw:
        raise ValueError('invalid_endpoint_name')
    try:
        url = urlsplit(raw)
        port = url.port
    except ValueError as exc:
        raise ValueError('invalid_endpoint') from exc
    if (url.scheme not in ('http', 'https') or not url.hostname or url.username is not None
            or url.password is not None or url.query or url.fragment):
        raise ValueError('invalid_endpoint')
    host = url.hostname.lower()
    path = url.path or ''
    if any(ch.isspace() for ch in path):
        raise ValueError('invalid_endpoint')
    if not local_host(host) and os.getenv('AB_ALLOW_REMOTE') != '1':
        raise ValueError('remote_endpoint')
    if '{cid}' in path:
        if path.count('{cid}') != 1:
            raise ValueError('invalid_endpoint')
        template = path
    else:
        prefix = path.rstrip('/')
        template = (prefix + '/ipfs/{cid}') if prefix else '/ipfs/{cid}'
    return Endpoint(name, url.scheme, host, port, template, raw)


def parse_endpoints(value):
    items = [item.strip() for item in value.split(',')]
    if not 2 <= len(items) <= 6 or any(not item for item in items):
        raise ValueError('endpoint_count')
    endpoints = []
    for index, item in enumerate(items, 1):
        left, sep, right = item.partition('=')
        if sep and '://' not in left and re.fullmatch(NAME_RE, left.strip().lower()):
            name, raw = left, right
        else:
            name, raw = 'e' + str(index), item
        ep = make_endpoint(name, raw)
        if any(ep.name == old.name or (ep.scheme, ep.host, ep.port, ep.template) ==
               (old.scheme, old.host, old.port, old.template) for old in endpoints):
            raise ValueError('duplicate_endpoint')
        endpoints.append(ep)
    return endpoints


def read(ep, cid, deadline, meta, row):
    conn_class = http.client.HTTPSConnection if ep.scheme == 'https' else http.client.HTTPConnection
    conn = conn_class(ep.host, ep.port, timeout=max(.001, deadline-time.monotonic()))
    limit = (1 if meta else 32) << 20
    decode = not meta and os.getenv('AB_DECODE') == '1'
    data = bytearray()
    digest = hashlib.sha256()
    size = 0
    try:
        request_start = time.monotonic()
        conn.request('GET', ep.target(cid), headers={'User-Agent':'ipfs-accelerator-ab/0.4'})
        with conn.getresponse() as res:
            row[row['stage']+'_ttfb_ms'] = round((time.monotonic()-request_start)*1000, 2)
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
    row[row['stage']+'_bytes'] = size
    row['bytes'] = row.get('bytes', 0) + size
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


def measure(ep, cid, start, timeout):
    row = {'stage':'meta'}
    deadline = start + timeout
    try:
        image = read(ep, cid, deadline, True, row)
        row['meta_ms'] = round((time.monotonic()-start)*1000, 2)
        row['stage'] = 'image'
        read(ep, image, deadline, False, row)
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


PATH_KEYS = tuple(stage+'_'+key for stage in ('meta','image') for key in ('winner','flight','bitswap'))


def path_breakdown(rows):
    paths = {}
    for stage in ('meta','image'):
        selected = [row for row in rows if stage == 'meta' or 'meta_ms' in row]
        paths[stage] = {key: dict(Counter(row.get(stage+'_'+key,'unknown') for row in selected))
                        for key in ('winner','flight','bitswap')}
    return paths


def has_attribution(rows):
    return any(key in row for row in rows for key in PATH_KEYS)


def compare_samples(samples, baseline, target):
    counts = Counter(dict(baseline_only=0, endpoint_only=0, failed_both=0, mismatch=0,
                          baseline_wins=0, endpoint_wins=0, ties=0))
    saved = []
    for sample in samples:
        a, b = sample[baseline], sample[target]
        if 'error' in a or 'error' in b:
            counts['failed_both' if 'error' in a and 'error' in b else
                   'baseline_only' if 'error' in b else 'endpoint_only'] += 1
        elif any(a[key] != b[key] for key in ('meta_sha','image_sha')):
            counts['mismatch'] += 1
        else:
            delta = round(a['ms']-b['ms'], 2)
            saved.append(delta)
            counts['endpoint_wins' if delta > 0 else 'baseline_wins' if delta < 0 else 'ties'] += 1
    return counts, saved


def summarize(pairs, names=None):
    if pairs and isinstance(pairs[0], tuple):
        names = ('A','B')
        samples = [dict(zip(names, pair)) for pair in pairs]
    else:
        samples = list(pairs)
        if names is None:
            names = tuple(samples[0]) if samples else ('A','B')
    names = tuple(names)

    def stats(rows):
        times = sorted(x['ms'] for x in rows if 'error' not in x)
        return dict(ok=len(times), success_pct=round(100*len(times)/len(rows), 2) if rows else None,
                    p50_ms=median(times) if times else None,
                    p95_ms=times[math.ceil(.95*len(times))-1] if times else None,
                    within_1s=sum(t <= 1000 for t in times),
                    errors=dict(Counter(x['stage']+':'+x['error'] for x in rows if 'error' in x)))

    endpoint_stats = {}
    endpoint_paths = {}
    attribution_paths = {}
    for name in names:
        rows = [sample[name] for sample in samples if name in sample]
        endpoint_stats[name] = stats(rows)
        endpoint_paths[name] = path_breakdown(rows)
        if has_attribution(rows):
            attribution_paths[name] = endpoint_paths[name]

    pairwise = {}
    if len(names) >= 2:
        baseline = names[0]
        for target in names[1:]:
            counts, saved = compare_samples(samples, baseline, target)
            pairwise[target] = dict(counts, matched=len(saved),
                                    saved_p50_ms=round(median(saved),2) if saved else None)

    total_mismatch = 0
    for sample in samples:
        successful = [sample[name] for name in names if name in sample and 'error' not in sample[name]]
        if successful and any(any(row[key] != successful[0][key] for key in ('meta_sha','image_sha'))
                              for row in successful[1:]):
            total_mismatch += 1

    result = dict(tested=len(samples), endpoints=endpoint_stats, pairwise=pairwise,
                  mismatch=total_mismatch, paths=attribution_paths)
    if len(names) == 2:
        first, second = names
        counts, saved = compare_samples(samples, first, second)
        legacy = Counter(dict(a_only=0, b_only=0, failed_both=0, mismatch=0,
                              a_wins=0, b_wins=0, ties=0))
        legacy.update(dict(a_only=counts['baseline_only'], b_only=counts['endpoint_only'],
                           failed_both=counts['failed_both'], mismatch=counts['mismatch'],
                           a_wins=counts['baseline_wins'], b_wins=counts['endpoint_wins'],
                           ties=counts['ties']))
        result.update(b_paths=endpoint_paths[second], A=endpoint_stats[first], B=endpoint_stats[second],
                      **legacy, matched=len(saved),
                      b_saved_p50_ms=round(median(saved),2) if saved else None)
    return result


class Benchmark(bsc.Feed):
    def __init__(self, endpoints, seconds, timeout):
        args = SimpleNamespace(bsc_wss=(bsc.ws_urls(os.environ['INTAKE_BSC_FLAP_WSS_ENDPOINT']) or [''])[0])
        super().__init__('ab-flap', args, None, None, service.root)
        self.endpoints, self.seconds, self.timeout = list(endpoints), seconds, timeout
        self.names = tuple(ep.name for ep in self.endpoints)
        self.ready = asyncio.Event()
        self.pairs, self.pending, self.seen = [], set(), set()
        self.counts = Counter()
        self.max_pending = max(1, 8//len(self.endpoints))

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
        if len(self.pending) >= self.max_pending:
            self.counts['busy'] += 1
            return
        task = asyncio.create_task(self.pair(cid, start, len(self.seen)-1))
        self.pending.add(task)
        task.add_done_callback(self.pending.discard)

    async def pair(self, cid, start, index):
        count = len(self.endpoints)
        shift = index % count
        order = self.endpoints[shift:] + self.endpoints[:shift]
        raw = await asyncio.gather(*(asyncio.to_thread(measure, ep, cid, start, self.timeout)
                                     for ep in order), return_exceptions=True)
        rows = {}
        for ep, result in zip(order, raw):
            rows[ep.name] = result if isinstance(result, dict) else dict(stage='worker', error=type(result).__name__)
        sample = {name: rows[name] for name in self.names}
        self.pairs.append(sample)
        event = dict(cid=cid, results=sample)
        if len(self.names) == 2:
            event.update(A=sample[self.names[0]], B=sample[self.names[1]])
        emit('ab_pair', **event)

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
            result = summarize(self.pairs, self.names)
            emit('ab_summary', complete=ok, unique=len(self.seen), skipped=dict(self.counts), **result)
        return 0 if ok and self.pairs and not result['mismatch'] and any(
            stats['ok'] for stats in result['endpoints'].values()) else 1


def configured_endpoints():
    custom = os.getenv('AB_ENDPOINTS', '')
    if custom.strip():
        return parse_endpoints(custom), {}
    kubo = local_endpoint(os.environ['IPFS_GATEWAY'])
    a = local_endpoint(os.getenv('AB_BASELINE') or kubo)
    b = local_endpoint('http://127.0.0.1:'+os.environ['GATEWAY_PORT'])
    if b in (a,kubo):
        raise ValueError()
    endpoints = [make_endpoint('A', a), make_endpoint('B', b)]
    return endpoints, dict(same_kubo_endpoint=a == kubo)


def main():
    try:
        endpoints, extra = configured_endpoints()
        seconds, timeout = int(os.getenv('AB_SECONDS','120')), int(os.getenv('AB_TIMEOUT','5'))
        if not 1 <= seconds <= 3600 or not 1 <= timeout <= 60:
            raise ValueError()
        if not (bsc.ws_urls(os.environ['INTAKE_BSC_FLAP_WSS_ENDPOINT']) or [''])[0].startswith('wss://'):
            raise ValueError()
        start = dict(endpoints={ep.name:ep.display for ep in endpoints}, **extra)
        if len(endpoints) == 2:
            start.update(A=endpoints[0].display, B=endpoints[1].display)
        emit('ab_start', **start)
        for ep in endpoints:
            port = ep.port or (443 if ep.scheme == 'https' else 80)
            with socket.create_connection((ep.host,port), timeout=3):
                pass
    except (ValueError,KeyError):
        emit('ab_config_error','ERROR',hint='check AB_ENDPOINTS/gateway endpoints, INTAKE_BSC_FLAP_WSS_ENDPOINT, AB_SECONDS and AB_TIMEOUT')
        return 2
    except OSError:
        emit('ab_unreachable','ERROR',arm=ep.name,hint='check endpoints, AB_ALLOW_REMOTE and GATEWAY_PORT')
        return 2
    return asyncio.run(Benchmark(endpoints,seconds,timeout).bench())


if __name__ == '__main__':
    raise SystemExit(main())
