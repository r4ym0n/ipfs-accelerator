"""Optional bounded shadow warmer. No user-supplied URLs or raw payload logs."""
import base64
import http.client
import json
import os
import queue
import random
import threading
import time
from collections import Counter
import probe
import watch
import service
from telemetry import emit

pages = queue.Queue(maxsize=8)
stats = Counter()


def event(kind, **row):
    if kind in ('head','ad','page','page_error','error','gap'):
        stats[kind] += 1
    if kind == 'page' and row['mh']:
        try:
            pages.put_nowait((time.monotonic(),row['mh']))
        except queue.Full:
            stats['queue_drop'] += 1


def idle():
    if os.statvfs('/data').f_bavail * os.statvfs('/data').f_frsize < (2 << 30):
        return False
    conn = http.client.HTTPConnection('127.0.0.1',int(os.environ['PORT']),timeout=1)
    try:
        conn.request('GET','/health')
        r = conn.getresponse()
        return r.status == 200 and json.loads(r.read())['queue'] == 0
    except (OSError, ValueError, http.client.HTTPException):
        return False
    finally:
        conn.close()


def image_result(state, _mh, size):
    stats['direct_image_' + state] += 1
    if state == 'written':
        stats['direct_image_bytes'] += size


def metadata_cid(kind, key):
    if kind == 'raw_token_ipfs':
        return probe.rawcid(key)
    if kind == 'pb_token_ipfs':
        return 'b' + base64.b32encode(bytes([1,112])+bytes.fromhex(key)).decode().lower().rstrip('=')
    raise ValueError('kind')


def write_metadata_block(api, cid, block):
    parsed = service.f.decode_cid(cid)
    codec = {service.f.CODEC_RAW:'raw', service.f.CODEC_DAG_PB:'dag-pb'}.get(parsed[0]) if parsed else None
    if not codec or len(block) > 4096 or not service.f.verify_block(parsed, block):
        return 'mismatch'
    body, headers = service.f.multipart_file(block, 'block')
    receipt = service.f.ipfs_api(api, 'block/put?cid-codec=' + codec + '&mhtype=sha2-256&pin=false',
                                 data=body, headers=headers, timeout=2)
    if not service.f.same_cid(json.loads(receipt).get('Key',''), cid):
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
                cid = metadata_cid(kind, mh.hex())
                state = write_metadata_block(self.api, cid, block)
            except (OSError, ValueError, http.client.HTTPException):
                state = 'failed'
            stats['meta_block_' + state] += 1
            if state == 'written':
                self.cids.append(cid)


def image_hint_roots():
    def send(*args, **kwargs):
        try:
            result = service.f.direct_warm(*args, **kwargs)
            stats['image_task_warmed'] += 1
            return result
        except (OSError, ValueError, http.client.HTTPException):
            stats['image_task_failed'] += 1
            raise
    return service.f.EarlyRoots(os.environ['ACCELERATOR_SOCKET'], os.environ['IPFS_API'],
                                send=send, source='ipni')


def one(h, key, images=None, image_tasks=None):
    sink = MetadataSink(os.environ['IPFS_API'])
    kwargs = {'metadata': sink}
    if images is not None:
        kwargs['images'] = images
    x = probe.test(h,key,'field',time.time(), **kwargs)
    stats['checked'] += 1
    if x.get('status') in (401,403,429):
        stats['blocked'] += 1
        watch.halt.set()
        return
    if not x.get('verified') or not x.get('image'):
        return
    try:
        meta = metadata_cid(x['kind'], key)
    except ValueError:
        return
    if image_tasks is not None:
        if image_tasks.offer(x['image'], meta=False):
            stats['image_task_offered'] += 1
        else:
            stats['image_task_skipped'] += 1
    sink.flush()
    if any(service.f.same_cid(meta, written) for written in sink.cids):
        stats['meta_written'] += 1
        return
    try:
        service.f.direct_warm(os.environ['ACCELERATOR_SOCKET'],os.environ['IPFS_API'],
                              meta,service.f.MAX_META_BYTES,6,'ipni')
        stats['meta_warmed'] += 1
    except (OSError, ValueError, http.client.HTTPException):
        stats['miss'] += 1


def run():
    images = None
    if os.getenv('PREHEAT_AD_IMAGES') == '1':
        from ad_images import ImageWorker
        images = ImageWorker(os.environ['IPFS_API'], image_result)
    image_tasks = image_hint_roots()
    watch.log = event
    h = http.client.HTTPSConnection('gateway-v3.pinata.cloud',timeout=3)
    while not watch.halt.is_set():
        observer = threading.Thread(target=watch.run,args=(300,),daemon=True)
        observer.start()
        next_report = time.monotonic() + 30
        while observer.is_alive() and not watch.halt.is_set():
            if time.monotonic() >= next_report:
                emit('advertisements',**stats)
                next_report = time.monotonic() + 30
            try:
                at, keys = pages.get(timeout=1)
            except queue.Empty:
                continue
            # Try a second hash on small pages only while budget and freshness allow.
            for key in random.sample(keys, min(len(keys), 2 if len(keys)<20 else 1)):
                if time.monotonic()-at > 5 or not idle() or watch.halt.is_set():
                    stats['skip'] += 1
                    break
                one(h,key,images,image_tasks)
                if watch.halt.wait(1):
                    break
        emit('advertisements',**stats)
        watch.halt.wait(5)
    h.close()
    if images is not None:
        images.close()


if __name__ == '__main__':
    run()
