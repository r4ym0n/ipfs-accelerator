"""Optional laboratory feeder. Only pass already authorized hints, never arbitrary origins."""
import hashlib
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import httpsleg


ORIGINS = {"j7m.io", "meta.uxento.io", "meta.thecompanysol.fun"}
IMAGES = ORIGINS | {"axiom-sol-v2.sfo3.cdn.digitaloceanspaces.com", "edge.uxento.io",
                    "static.datapi.jup.ag", "pbs.twimg.com"}


@dataclass(frozen=True)
class Asset:
    metadata: bytes
    image: bytes


def fetch(ref):
    end = time.time() + 7
    meta = httpsleg.get(httpsleg.target(ref, ORIGINS), 1 << 20, True, end)
    image = json.loads(meta)["image"]
    data = httpsleg.get(httpsleg.target(image, IMAGES), 5 << 20, True, end)
    if not httpsleg.service.f.looks_like_image(data):
        raise ValueError("image")
    return Asset(meta, data)


class Hints:
    """Only joins an exact mint+URI pair. Call normal reader on any miss."""
    def __init__(self, loader=fetch, clock=time.monotonic):
        self.loader = loader
        self.clock = clock
        self.pool = ThreadPoolExecutor(2, thread_name_prefix="r144")
        self.jobs = {}
        self.lock = threading.Lock()

    def close(self):
        self.pool.shutdown(wait=True, cancel_futures=True)
        with self.lock:
            self.jobs.clear()

    @staticmethod
    def key(mint, ref):
        if not isinstance(mint, str) or not mint or len(mint)>64:
            raise ValueError("mint")
        httpsleg.target(ref, ORIGINS)
        return mint, hashlib.sha256(ref.encode()).digest()

    def offer(self, mint, ref):
        key = self.key(mint, ref)
        with self.lock:
            now = self.clock()
            for k,(expiry,f) in list(self.jobs.items()):
                if f.done() and (expiry <= now or f.exception() is not None):
                    del self.jobs[k]
            if key in self.jobs or len(self.jobs)>=8 or sum(not f.done() for _,f in self.jobs.values())>=2:
                return False
            self.jobs[key] = now+3, self.pool.submit(self.loader, ref)
            return True

    def take(self, mint, ref, budget_ms=0):
        key = self.key(mint, ref)
        with self.lock:
            hit = self.jobs.get(key)
        if not hit or self.clock() >= hit[0]:
            return None
        try:
            result = hit[1].result(timeout=max(0, min(20,budget_ms))/1000)
        except Exception:
            return None
        return result if self.clock() < hit[0] else None

