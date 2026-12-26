#!/usr/bin/env python3
"""R276 non-invasive upload/IPNI visibility versus transaction observer.

Follows Pinata's public IPNI advertisement chain and records the first locally
verified visibility time of each advertised sha2-256 multihash. In the same
window it records PumpDev and optional Helius pre-execution pump.fun creates.
It only reads public index objects and chain feeds; it does not probe user
content, write to IPFS, or log API keys.
"""
import argparse
import asyncio
import base64
import concurrent.futures as cf
import email.utils
import http.client
import json
import os
import re
import sys
import threading
import time
import urllib.parse


ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")
sys.path.insert(0, ROOT + "/research/rounds/r275")

from fetchd_core import MH_SHA2_256, decode_cid, verify_block  # noqa: E402

HOST = "production-epr-ipfs-ads.s3.us-east-1.amazonaws.com"
PROVIDER = "Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4"
LINK_RE = re.compile(r"baguqeera[a-z2-7]{52}")
MAX_OBJECT_BYTES = 1024 * 1024


def now_row_time():
    return time.time() * 1000, time.monotonic_ns()


def parse_http_date_ms(value):
    if not value:
        return 0
    try:
        return int(email.utils.parsedate_to_datetime(value).timestamp() * 1000)
    except (TypeError, ValueError, OverflowError):
        return 0


def cid_sha256_multihash_hex(cid):
    parsed = decode_cid(cid or "")
    if not parsed or parsed[1] != MH_SHA2_256:
        return ""
    return "1220" + parsed[2].hex()


def safe_error(exc):
    if isinstance(exc, ValueError) and str(exc) in {"cid", "link", "size", "provider", "401", "403", "404", "429"}:
        return str(exc)
    return type(exc).__name__


class IPNIObjects:
    def __init__(self):
        self.local = threading.local()

    def get(self, key):
        if key != "head" and not LINK_RE.fullmatch(key):
            raise ValueError("link")
        if not hasattr(self.local, "conn"):
            self.local.conn = http.client.HTTPSConnection(HOST, timeout=4)
        conn = self.local.conn
        try:
            conn.request("GET", "/" + key, headers={"User-Agent": "ipfs-accelerator-r276/1"})
            response = conn.getresponse()
            status = response.status
            last_modified = response.getheader("Last-Modified")
            data = response.read(MAX_OBJECT_BYTES + 1)
            if status != 200:
                raise ValueError(str(status))
            if len(data) > MAX_OBJECT_BYTES:
                raise ValueError("size")
            if key != "head" and not verify_block(decode_cid(key), data):
                raise ValueError("cid")
            return json.loads(data), len(data), parse_http_date_ms(last_modified)
        except Exception:
            conn.close()
            if hasattr(self.local, "conn"):
                del self.local.conn
            raise


class IPNIScanner(threading.Thread):
    """Fresh-first reader of the fixed public Pinata IPNI publisher."""

    def __init__(self, recorder, duration, interval=1.2, backfill_depth=8, steady_depth=8, max_pages=8):
        super().__init__(daemon=True, name="r276-ipni-scanner")
        self.recorder = recorder
        self.duration = duration
        self.interval = interval
        self.backfill_depth = backfill_depth
        self.steady_depth = steady_depth
        self.max_pages = max_pages
        self.stop_event = threading.Event()
        self.objects = IPNIObjects()
        self.seen_ads = set()
        self.seen_mh = set()
        self.lock = threading.Lock()
        self.retry_entries = []
        self.retry_ads = []
        self.retry_ad_keys = set()
        self.stats = {
            "heads": 0, "ads": 0, "entry_hashes": 0, "new_entry_hashes": 0,
            "duplicate_entry_hashes": 0, "pages": 0, "errors": 0, "entry_retries": 0,
        }

    def stop(self):
        self.stop_event.set()

    def emit_event(self, event, **extra):
        time_ms, mono_ns = now_row_time()
        self.recorder.emit({"type": "ipni_event", "event": event,
                            "time_ms": time_ms, "mono_ns": mono_ns, **extra})

    def queue_entries_retry(self, ad_key, entries_key, depth, ad_modified_ms):
        with self.lock:
            self.retry_entries.append((ad_key, entries_key, depth, ad_modified_ms))
            self.stats["entry_retries"] += 1
        self.emit_event("entries_retry", ad=ad_key, key=entries_key, depth=depth)

    def submit_entry_retries(self, pool):
        with self.lock:
            jobs = list(self.retry_entries)
            self.retry_entries.clear()
        for job in jobs:
            if not self.stop_event.is_set():
                pool.submit(self.scan_entries, *job)

    def queue_ad_retry(self, key, depth, limit):
        with self.lock:
            if key in self.retry_ad_keys:
                return
            self.retry_ad_keys.add(key)
            self.retry_ads.append((key, depth, limit))
        self.emit_event("ad_retry", key=key, depth=depth, limit=limit)

    def submit_ad_retries(self, pool):
        with self.lock:
            jobs = list(self.retry_ads)
            self.retry_ads.clear()
            self.retry_ad_keys.clear()
        for key, depth, limit in jobs:
            if not self.stop_event.is_set():
                self.scan_ad_chain(pool, key, depth, limit)

    def scan_entries(self, ad_key, entries_key, depth, ad_modified_ms=0):
        key = entries_key
        for page in range(self.max_pages):
            if self.stop_event.is_set():
                return
            obj = size = modified_ms = None
            for attempt in range(2):
                try:
                    obj, size, modified_ms = self.objects.get(key)
                    break
                except Exception as exc:  # noqa: BLE001
                    if attempt or self.stop_event.is_set():
                        self.stats["errors"] += 1
                        self.emit_event("page_error", ad=ad_key, key=key, depth=depth, page=page,
                                        reason=safe_error(exc))
                        self.queue_entries_retry(ad_key, entries_key, depth, ad_modified_ms)
                        return
                    self.stop_event.wait(0.2)
            scan_time_ms, scan_mono_ns = now_row_time()
            rows = []
            duplicates = 0
            with self.lock:
                for index, item in enumerate(obj.get("Entries") or []):
                    try:
                        mh = base64.b64decode(((item.get("/") or {}).get("bytes") or "") + "===").hex()
                    except Exception:  # noqa: BLE001
                        continue
                    self.stats["entry_hashes"] += 1
                    row = {
                        "type": "ipni_entry", "mh": mh, "scan_time_ms": scan_time_ms,
                        "scan_mono_ns": scan_mono_ns, "object_last_modified_ms": modified_ms,
                        "ad": ad_key, "entries_key": key, "ad_depth": depth,
                        "ad_last_modified_ms": ad_modified_ms,
                        "page": page, "entry_index": index, "object_bytes": size,
                    }
                    if mh in self.seen_mh:
                        duplicates += 1
                        row["type"] = "ipni_entry_duplicate"
                        rows.append(row)
                        continue
                    self.seen_mh.add(mh)
                    rows.append(row)
            self.stats["new_entry_hashes"] += sum(1 for row in rows if row["type"] == "ipni_entry")
            self.stats["duplicate_entry_hashes"] += duplicates
            self.stats["pages"] += 1
            for row in rows:
                self.recorder.emit(row)
            next_key = ((obj.get("Next") or {}).get("/") or "")
            if not next_key:
                return
            key = next_key
        self.emit_event("page_cap", ad=ad_key, key=entries_key, depth=depth)

    def scan_ad_chain(self, pool, start_key, start_depth, limit):
        key = start_key
        for depth in range(start_depth, limit):
            if not key or key in self.seen_ads or self.stop_event.is_set():
                break
            try:
                ad, size, modified_ms = self.objects.get(key)
            except Exception as exc:  # noqa: BLE001
                self.stats["errors"] += 1
                self.emit_event("ad_error", key=key, depth=depth, reason=safe_error(exc))
                self.queue_ad_retry(key, depth, limit)
                break
            scan_time_ms, scan_mono_ns = now_row_time()
            if ad.get("Provider") != PROVIDER:
                raise ValueError("provider")
            previous = ((ad.get("PreviousID") or {}).get("/") or "")
            remove = ad.get("IsRm") is not False
            entries_key = ((ad.get("Entries") or {}).get("/") or "")
            self.seen_ads.add(key)
            self.stats["ads"] += 1
            self.recorder.emit({
                "type": "ipni_ad", "key": key, "scan_time_ms": scan_time_ms,
                "scan_mono_ns": scan_mono_ns, "object_last_modified_ms": modified_ms,
                "object_bytes": size, "depth": depth, "previous": previous,
                "entries_key": entries_key, "remove": remove,
            })
            if entries_key and not remove:
                pool.submit(self.scan_entries, key, entries_key, depth, modified_ms)
            key = previous

    def scan_head_once(self, pool, first):
        doc, _size, head_modified_ms = self.objects.get("head")
        head_key = ((doc.get("head") or {}).get("/") or "")
        self.stats["heads"] += 1
        self.emit_event("head", key=head_key, object_last_modified_ms=head_modified_ms)
        limit = self.backfill_depth if first else self.steady_depth
        self.scan_ad_chain(pool, head_key, 0, limit)

    def run(self):
        end = time.monotonic() + self.duration
        self.emit_event("scanner_start", duration=self.duration)
        with cf.ThreadPoolExecutor(max_workers=4, thread_name_prefix="r276-ipni") as pool:
            first = True
            while time.monotonic() < end and not self.stop_event.is_set():
                started = time.monotonic()
                try:
                    self.submit_ad_retries(pool)
                    self.submit_entry_retries(pool)
                    self.scan_head_once(pool, first)
                    first = False
                except Exception as exc:  # noqa: BLE001
                    self.stats["errors"] += 1
                    self.emit_event("error", reason=safe_error(exc))
                    self.stop_event.wait(2)
                self.stop_event.wait(max(0.0, self.interval - (time.monotonic() - started)))
        self.emit_event("scanner_end", **self.stats, seen_ads=len(self.seen_ads), seen_mh=len(self.seen_mh))


def load_r275_observer():
    try:
        import observe_image_lead as observer  # type: ignore
    except ImportError as exc:
        raise RuntimeError("R276 chain sources require the websockets package") from exc
    return observer


def reset_output(path):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8"):
        pass


async def run(args):
    r275 = load_r275_observer()
    reset_output(args.out)
    recorder = r275.Recorder(args.out)
    stop = asyncio.Event()
    scanner = IPNIScanner(recorder, args.duration + args.scanner_tail, interval=args.scan_interval,
                          backfill_depth=args.backfill_ads, steady_depth=args.steady_ads,
                          max_pages=args.max_entry_pages)
    scanner.start()
    recorder.event("run", "start", duration=args.duration)
    tasks = [asyncio.create_task(r275.supervise(
        "pumpdev", lambda: r275.pumpdev_source(recorder, args.pumpdev_wss, stop), recorder, stop))]
    api_key = os.environ.get(args.helius_api_key_env, "").strip()
    if args.enable_preprocessed and api_key:
        beta = r275.endpoint_with_key(args.helius_beta_wss, api_key)
        tasks.append(asyncio.create_task(r275.supervise(
            "helius-preprocessed",
            lambda: r275.preprocessed_source(recorder, beta, stop, args.preprocessed_max_messages,
                                             args.preprocessed_max_credits),
            recorder, stop, secrets=(api_key,))))
    elif args.enable_preprocessed:
        recorder.event("run", "preprocessed_disabled", reason="missing_env:" + args.helius_api_key_env)

    started = time.monotonic()
    try:
        while time.monotonic() - started < args.duration:
            if tasks and all(task.done() for task in tasks):
                break
            await asyncio.sleep(0.5)
    finally:
        stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        scanner.join(timeout=args.scanner_tail + args.scanner_grace)
        if scanner.is_alive():
            scanner.stop()
            scanner.join(timeout=args.scanner_grace)
        recorder.event("run", "end", duration_actual_ms=int((time.monotonic() - started) * 1000),
                       scanner_alive=scanner.is_alive())
        recorder.close()


def positive_or_zero(value):
    out = float(value)
    if out < 0:
        raise argparse.ArgumentTypeError("must be >= 0")
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True)
    parser.add_argument("--duration", type=float, default=600)
    parser.add_argument("--pumpdev-wss", default="wss://pumpdev.io/ws")
    parser.add_argument("--scan-interval", type=positive_or_zero, default=1.2)
    parser.add_argument("--backfill-ads", type=int, default=8)
    parser.add_argument("--steady-ads", type=int, default=8)
    parser.add_argument("--max-entry-pages", type=int, default=8)
    parser.add_argument("--scanner-tail", type=positive_or_zero, default=15,
                        help="extra seconds to keep following IPNI after chain sources stop")
    parser.add_argument("--scanner-grace", type=positive_or_zero, default=10)
    parser.add_argument("--enable-preprocessed", action="store_true")
    parser.add_argument("--helius-api-key-env", default="HELIUS_API_KEY")
    parser.add_argument("--helius-beta-wss", default="wss://beta.helius-rpc.com/")
    parser.add_argument("--preprocessed-max-messages", type=int, default=0)
    parser.add_argument("--preprocessed-max-credits", type=positive_or_zero, default=0)
    args = parser.parse_args()
    if args.enable_preprocessed and not (args.preprocessed_max_messages or args.preprocessed_max_credits):
        parser.error("preprocessed requires a message or credit cap")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
