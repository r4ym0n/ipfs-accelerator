"""Optional, bounded raw image reuse. Never fetch by a URL supplied in a block."""
import base64
import hashlib
import io
import json
import queue
import threading
import time
import fetchd

MAX_BLOCK = 256 << 10

def signature(data):
    return data.startswith((b'\xff\xd8\xff', b'\x89PNG\r\n\x1a\n', b'GIF87a', b'GIF89a')) or (
        data[:4] == b'RIFF' and data[8:12] == b'WEBP')

def warm(api, mh, block):
    if not (0 < len(block) <= MAX_BLOCK and signature(block)):
        return 'unsupported'
    if mh != b'\x12\x20' + hashlib.sha256(block).digest():
        return 'mismatch'
    from PIL import Image
    with Image.open(io.BytesIO(block), formats=['JPEG','PNG','WEBP','GIF']) as im:
        if im.width * im.height > 16_000_000:
            return 'pixels'
        im.load()
    expected = 'b' + base64.b32encode(b'\x01\x55' + mh).decode().lower().rstrip('=')
    body, headers = fetchd.multipart_file(block, 'block')
    receipt = fetchd.ipfs_api(api, 'block/put?cid-codec=raw&mhtype=sha2-256&pin=false',
                              data=body, headers=headers, timeout=2)
    if json.loads(receipt).get('Key') != expected:
        return 'wrong_receipt'
    return 'written'

class ImageWorker:
    def __init__(self, api, report):
        self.api, self.report = api, report
        self.jobs = queue.Queue(12)
        self.worker = threading.Thread(target=self.run, daemon=True)
        self.worker.start()

    def offer(self, mh, block):
        if len(block)>MAX_BLOCK or not signature(block):
            return
        try:
            self.jobs.put_nowait((time.monotonic(), mh, block))
        except queue.Full:
            self.report('full', mh, 0)

    def run(self):
        while True:
            item = self.jobs.get()
            if item is None:
                return
            at, mh, block = item
            try:
                state = 'stale' if time.monotonic()-at>3 else warm(self.api,mh,block)
            except Exception:
                state = 'failed'
            self.report(state, mh, len(block))
            time.sleep(.1)

    def close(self):
        self.jobs.put(None)
        self.worker.join()
