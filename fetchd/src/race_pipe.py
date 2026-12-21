"""Optional local JSONL adapter. Input line numbers identify out-of-order replies."""
import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import sys
import threading
import time

if __package__:
    from .image_race import ImageRace, gateway_reader
else:
    from image_race import ImageRace, gateway_reader


def serve(engine, lines, write, capacity=12):
    slots = threading.BoundedSemaphore(capacity)
    lock = threading.Lock()

    def reply(seq, **fields):
        with lock:
            write(dict(seq=seq, **fields))

    def resolve(seq, meta, start):
        try:
            cid, data, path, mode = engine.resolve(meta, timeout=10-(time.monotonic()-start))
            reply(seq, image=cid, sha256=hashlib.sha256(data).hexdigest(),
                  path=path, flight=mode, ms=round(1000*(time.monotonic()-start), 2))
        except Exception as exc:
            reply(seq, error=type(exc).__name__)
        finally:
            slots.release()

    with cf.ThreadPoolExecutor(capacity) as pool:
        for seq, line in enumerate(lines, 1):
            start = time.monotonic()
            try:
                if len(line) > 16384:
                    raise ValueError
                obj = json.loads(line)
                if not isinstance(obj, dict) or not (obj.get('meta') or obj.get('image')):
                    raise ValueError
            except (ValueError, RecursionError):
                reply(seq, error='invalid')
                continue
            status = engine.offer(obj['image']) if obj.get('image') else None
            if not obj.get('meta'):
                reply(seq, hint=status)
            elif slots.acquire(False):
                pool.submit(resolve, seq, obj['meta'], start)
            else:
                reply(seq, error='busy')


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument('--gateway', required=True)
    parser.add_argument('--state', required=True)
    args = parser.parse_args()
    engine = ImageRace(gateway_reader(args.gateway), args.state)
    try:
        serve(engine, sys.stdin, lambda row: print(json.dumps(row), flush=True))
    finally:
        engine.close()
