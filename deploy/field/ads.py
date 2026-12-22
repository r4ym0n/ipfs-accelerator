"""Optional bounded shadow warmer. No user-supplied URLs or raw payload logs."""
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


def one(h, key, images=None):
    x = probe.test(h,key,'field',time.time(), **({} if images is None else dict(images=images)))
    stats['checked'] += 1
    if x.get('status') in (401,403,429):
        stats['blocked'] += 1
        watch.halt.set()
        return
    if not x.get('verified') or not x.get('image'):
        return
    kind = x['kind']
    if kind == 'raw_token_ipfs':
        meta = probe.rawcid(key)
    elif kind == 'pb_token_ipfs':
        import base64
        meta = 'b' + base64.b32encode(bytes([1,112])+bytes.fromhex(key)).decode().lower().rstrip('=')
    else:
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
                one(h,key,images)
                if watch.halt.wait(1):
                    break
        emit('advertisements',**stats)
        watch.halt.wait(5)
    h.close()
    if images is not None:
        images.close()


if __name__ == '__main__':
    run()
