#!/usr/bin/env python3
"""R277 same-window union of IPNI shadow probing and chain-triggered metadata fetch.

The observer records PumpDev, public Solana logs, optional Helius preprocessed
transactions, and a production-shaped fresh-first IPNI entries probe. It emits
validated metadata→image-CID rows for both the IPNI arm and the chain-triggered
accelerated arm so the analyzer can measure the first correct image CID actually
available in either path. It only reads public index/content and never writes IPFS.
"""
import argparse
import asyncio
import base64
import http.client
import json
import os
import queue
import sys
import threading
import time
import urllib.parse
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")
sys.path.insert(0, ROOT + "/research/rounds/r275")
sys.path.insert(0, ROOT + "/research/rounds/r276")

from fetchd_core import (cid_identity_key, dag_pb_links, decode_cid, pb_fields,
                         read_varint, verify_block)  # noqa: E402
import observe_image_lead as r275  # noqa: E402
import observe_upload_gap as r276  # noqa: E402

PROBE_HOST = "gateway-v3.pinata.cloud"
MAX_PROBE_BYTES = 4096


def cid_from_multihash_hex(mh_hex, codec):
    try:
        mh = bytes.fromhex(mh_hex)
    except ValueError:
        return ""
    if len(mh) != 34 or mh[:2] != b"\x12\x20":
        return ""
    return "b" + base64.b32encode(bytes([1, codec]) + mh).decode().lower().rstrip("=")


def single_block_unixfs_data(block):
    """Return inline UnixFS file data only for a linkless single DAG-PB block."""
    node_data = None
    try:
        for field, wire, value in pb_fields(block):
            if field == 2:
                return None
            if field == 1 and wire == 2:
                node_data = value
    except ValueError:
        return None
    if not node_data:
        return None
    file_type = None
    chunks = []
    try:
        for field, wire, value in pb_fields(node_data):
            if field == 1 and wire == 0:
                file_type = value
            elif field == 2 and wire == 2:
                chunks.append(value)
    except ValueError:
        return None
    if file_type not in (0, 2) or len(chunks) != 1:
        return None
    return chunks[0]


def unixfs_data_prefix(block):
    """Best-effort UnixFS Data payload from a complete or truncated PB block."""
    try:
        key, i = read_varint(block, 0)
        if key >> 3 != 1 or key & 7 != 2:
            return b""
        size, i = read_varint(block, i)
        data = block[i:i + size]
        key, j = read_varint(data, 0)
        while j < len(data):
            field, wire = key >> 3, key & 7
            if wire == 0:
                _, j = read_varint(data, j)
            elif wire == 2:
                size, j = read_varint(data, j)
                if field == 2:
                    return data[j:j + size]
                j += size
            else:
                return b""
            if j >= len(data):
                break
            key, j = read_varint(data, j)
    except (ValueError, IndexError):
        return b""
    return b""


def image_prefix_kind(block):
    """Recognize pump-supported image bytes in raw or UnixFS data prefixes."""
    candidates = ((block, 0x55),)
    inline = single_block_unixfs_data(block)
    if inline is not None:
        candidates += ((inline, 0x70),)
    else:
        prefix = unixfs_data_prefix(block)
        if prefix:
            candidates += ((prefix, 0x70),)
    for content, codec in candidates:
        if (content.startswith(b"\x89PNG\r\n\x1a\n") or
                content.startswith(b"\xff\xd8\xff") or
                content.startswith((b"GIF87a", b"GIF89a")) or
                (len(content) >= 12 and content[:4] == b"RIFF" and content[8:12] == b"WEBP")):
            return codec
    return 0


def cid_from_parsed(parsed):
    codec, code, digest = parsed
    if len(digest) > 255:
        return ""
    mh = bytes([code, len(digest)]) + digest
    return "b" + base64.b32encode(bytes([1, codec]) + mh).decode().lower().rstrip("=")


def linked_unixfs_child(block):
    """Return the first linked CID for a DAG-PB UnixFS file root."""
    try:
        node_data = None
        for field, wire, value in pb_fields(block):
            if field == 1 and wire == 2:
                node_data = value
        if not node_data:
            return ""
        file_type = None
        for field, wire, value in pb_fields(node_data):
            if field == 1 and wire == 0:
                file_type = value
        if file_type != 2:
            return ""
        links = dag_pb_links(block)
        return cid_from_parsed(links[0]) if links else ""
    except (ValueError, IndexError):
        return ""


def fetch_pinata_prefix(cid, conn, timeout=4, limit=32):
    try:
        conn.request("GET", "/ipfs/" + cid + "?format=raw",
                     headers={"Accept": "application/vnd.ipld.raw",
                              "User-Agent": "ipfs-accelerator-r277/1",
                              "Range": "bytes=0-" + str(limit - 1)})
        response = conn.getresponse()
        return response.status, response.read(limit + 1), ""
    except Exception as exc:  # noqa: BLE001
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
        return 0, b"", type(exc).__name__


def attach_linked_image_candidate(row, mh_hex, block, conn):
    child = linked_unixfs_child(block)
    if not child:
        return row
    status, prefix, error = fetch_pinata_prefix(child, conn, limit=64)
    row["image_child_status"] = status
    if error:
        row["image_child_error"] = error
    if status not in (200, 206) or not prefix:
        return row
    if image_prefix_kind(prefix) != 0x55:
        return row
    cid = cid_from_multihash_hex(mh_hex, 0x70)
    if not cid:
        return row
    row["image_cid"] = cid
    row["image_identity"] = cid_identity_key(cid)
    row["image_prefix_verified"] = False
    row["image_block_kind"] = "pb_linked_image"
    row["image_child_cid"] = child
    return row


def attach_image_candidate(row, mh_hex, block, verified):
    codec = image_prefix_kind(block)
    if not codec:
        return row
    cid = cid_from_multihash_hex(mh_hex, codec)
    if not cid:
        return row
    row["image_cid"] = cid
    row["image_identity"] = cid_identity_key(cid)
    row["image_prefix_verified"] = bool(verified)
    row["image_block_kind"] = "raw_image" if codec == 0x55 else "pb_image"
    return row


def metadata_content_kind(block):
    """Classify a small verified block as raw/pb token metadata and extract image."""
    content = block
    kind = "raw"
    if not block.lstrip().startswith(b"{"):
        content = single_block_unixfs_data(block)
        if content is None:
            return "", "", b""
        kind = "pb"
    try:
        metadata = json.loads(content.decode("utf-8", "strict"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return "", "", b""
    if not isinstance(metadata, dict):
        return "", "", b""
    image = metadata.get("image")
    name = metadata.get("name")
    symbol = metadata.get("symbol")
    if not all(isinstance(x, str) and x.strip() for x in (name, symbol, image)):
        return "", "", b""
    return kind, image.strip(), content


def fetch_filebase_prefix(cid, timeout=4):
    """Best-effort public-gateway fallback for gateway-v3 replication lag."""
    url = "https://ipfs.filebase.io/ipfs/" + cid
    request = urllib.request.Request(url, headers={
        "User-Agent": "ipfs-accelerator-r277/1",
        "Range": "bytes=0-" + str(MAX_PROBE_BYTES - 1),
    })
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read(MAX_PROBE_BYTES + 1)
            content_range = response.headers.get("Content-Range") or ""
            size = 0
            if "/" in content_range:
                try:
                    size = int(content_range.rsplit("/", 1)[1])
                except ValueError:
                    pass
            return response.status, body, size, ""
    except Exception as exc:  # noqa: BLE001
        return getattr(exc, "code", 0) or 0, b"", 0, type(exc).__name__


def probe_entry_metadata(mh_hex, conn, timeout=4):
    """Fetch and validate one entries multihash as a small metadata block."""
    start_ns = time.monotonic_ns()
    raw_cid = cid_from_multihash_hex(mh_hex, 0x55)
    row = {"status": 0, "transport": PROBE_HOST, "bytes": 0}
    if not raw_cid:
        row["error"] = "bad_multihash"
        return row
    try:
        conn.request("GET", "/ipfs/" + raw_cid + "?format=raw",
                     headers={"Accept": "application/vnd.ipld.raw",
                              "User-Agent": "ipfs-accelerator-r277/1",
                              "Range": "bytes=0-" + str(MAX_PROBE_BYTES - 1)})
        response = conn.getresponse()
        row["status"] = response.status
        content_range = response.getheader("Content-Range") or ""
        if "/" in content_range:
            try:
                row["object_size"] = int(content_range.rsplit("/", 1)[1])
            except ValueError:
                pass
        body = response.read(MAX_PROBE_BYTES + 1)
    except Exception as exc:  # noqa: BLE001
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
        row["error"] = type(exc).__name__
        row["total_ms"] = (time.monotonic_ns() - start_ns) / 1e6
        return row
    row["bytes"] = len(body)
    if row["status"] == 404:
        fb_status, fb_body, fb_size, fb_error = fetch_filebase_prefix(raw_cid, timeout)
        row["fallback_status"] = fb_status
        if fb_error:
            row["fallback_error"] = fb_error
        if fb_status in (200, 206) and fb_body:
            row["transport"] = "ipfs.filebase.io"
            row["status"] = fb_status
            row["object_size"] = fb_size
            body = fb_body
            row["bytes"] = len(body)
    if row["status"] not in (200, 206) or not body:
        row["error"] = "http_status"
        row["total_ms"] = (time.monotonic_ns() - start_ns) / 1e6
        return row
    if len(body) > MAX_PROBE_BYTES:
        row["error"] = "probe_too_large"
        attach_image_candidate(row, mh_hex, body[:MAX_PROBE_BYTES], False)
        row["total_ms"] = (time.monotonic_ns() - start_ns) / 1e6
        return row
    if not verify_block(decode_cid(raw_cid), body):
        if row["status"] == 206 and row.get("object_size", 0) > len(body):
            row["error"] = "object_larger_than_probe"
        else:
            row["error"] = "unverified_prefix_or_hash"
        attach_image_candidate(row, mh_hex, body, False)
        row["total_ms"] = (time.monotonic_ns() - start_ns) / 1e6
        return row
    kind, image, content = metadata_content_kind(body)
    if not kind:
        row["error"] = "not_token_metadata"
        attach_image_candidate(row, mh_hex, body, True)
        if "image_cid" not in row:
            attach_linked_image_candidate(row, mh_hex, body, conn)
        row["total_ms"] = (time.monotonic_ns() - start_ns) / 1e6
        return row
    codec = 0x55 if kind == "raw" else 0x70
    cid = cid_from_multihash_hex(mh_hex, codec)
    done_ms, done_ns = r276.now_row_time()
    row.update({
        "validated": True, "kind": kind + "_token_ipfs", "image": image, "cid": cid,
        "metadata_identity": cid_identity_key(cid), "metadata_bytes": len(content),
        "total_ms": (done_ns - start_ns) / 1e6,
        "validated_mono_ns": done_ns, "validated_time_ms": done_ms,
    })
    return row


class ProbeRateLimiter:
    def __init__(self, rate):
        self.rate = max(0.1, float(rate))
        self.capacity = max(1.0, self.rate)
        self.tokens = self.capacity
        self.updated = time.monotonic()
        self.cooldown_until = 0.0
        self.lock = threading.Lock()

    def acquire(self, stop):
        while not stop.is_set():
            with self.lock:
                now = time.monotonic()
                if now < self.cooldown_until:
                    wait = self.cooldown_until - now
                else:
                    self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
                    self.updated = now
                    if self.tokens >= 1:
                        self.tokens -= 1
                        return True
                    wait = (1 - self.tokens) / self.rate
            stop.wait(min(wait, 0.25))
        return False

    def backoff(self, seconds):
        with self.lock:
            self.cooldown_until = max(self.cooldown_until, time.monotonic() + seconds)
            self.tokens = 0.0
            self.updated = self.cooldown_until


class IPNIProbeRunner:
    """Bounded fresh-first entries probe; emits validated metadata→image rows."""

    def __init__(self, recorder, workers=4, rate=16.0, queue_size=32768):
        self.recorder = recorder
        self.workers = max(1, int(workers))
        self.rate = ProbeRateLimiter(rate)
        self.jobs = queue.PriorityQueue(maxsize=queue_size)
        self.seen = set()
        self.seq = 0
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.threads = []
        self.stats_lock = threading.Lock()
        self.stats = {"offered": 0, "enqueued": 0, "queue_drop": 0, "probed": 0,
                      "validated": 0, "not_token_metadata": 0, "errors": 0}

    def incr(self, key, amount=1):
        with self.stats_lock:
            self.stats[key] = self.stats.get(key, 0) + amount

    def offer(self, scan_row):
        mh = scan_row.get("mh") or ""
        if len(mh) != 68 or not mh.startswith("1220"):
            return
        self.incr("offered")
        scan_t = (scan_row.get("scan_time_ms") or time.time() * 1000) / 1000
        depth = scan_row.get("ad_depth") or scan_row.get("depth") or 0
        with self.lock:
            if mh in self.seen:
                return
            self.seen.add(mh)
            self.seq += 1
            try:
                self.jobs.put_nowait((depth, -scan_t, self.seq, scan_row))
                self.incr("enqueued")
            except queue.Full:
                self.seen.remove(mh)
                self.incr("queue_drop")

    def start(self):
        for index in range(self.workers):
            thread = threading.Thread(target=self.worker, args=(index,), daemon=True,
                                      name="r277-ipni-probe-" + str(index))
            thread.start()
            self.threads.append(thread)

    def worker(self, index):
        conn = http.client.HTTPSConnection(PROBE_HOST, timeout=4)
        while not self.stop_event.is_set() or not self.jobs.empty():
            try:
                scan_row = self.jobs.get(timeout=0.2)[3]
            except queue.Empty:
                continue
            if not self.rate.acquire(self.stop_event):
                return
            try:
                result = probe_entry_metadata(scan_row["mh"], conn)
            except Exception as exc:  # noqa: BLE001
                result = {"status": 0, "transport": PROBE_HOST, "bytes": 0,
                          "error": "internal_" + type(exc).__name__,
                          "total_ms": 0}
            self.incr("probed")
            time_ms, mono_ns = r276.now_row_time()
            probe_row = {
                "type": "ipni_probe", "mh": scan_row["mh"], "scan_mono_ns": scan_row.get("scan_mono_ns") or 0,
                "ad": scan_row.get("ad") or "", "page": scan_row.get("page") or 0,
                "channel": scan_row.get("channel") or "entries",
                "time_ms": time_ms, "mono_ns": mono_ns,
            }
            probe_row.update(result)
            self.recorder.emit(probe_row)
            if result.get("image_cid"):
                image_probe_row = {
                    "type": "ipni_image", "mh": scan_row["mh"],
                    "scan_mono_ns": scan_row.get("scan_mono_ns") or 0,
                    "ad": scan_row.get("ad") or "", "page": scan_row.get("page") or 0,
                    "time_ms": time_ms, "mono_ns": mono_ns,
                }
                for key in ("image_cid", "image_identity", "image_prefix_verified",
                            "image_block_kind", "image_child_cid", "image_child_status",
                            "image_child_error", "status", "transport", "bytes", "error"):
                    if key in result:
                        image_probe_row[key] = result[key]
                self.recorder.emit(image_probe_row)
                self.incr("image_candidates")
            if result.get("status") == 429:
                self.rate.backoff(10)
            if result.get("validated"):
                self.incr("validated")
                image_row = {
                    "type": "image_cid", "chain": "solana",
                    "arm": scan_row.get("channel") or "ipni",
                    "trigger_source": scan_row.get("channel") or "ipni",
                    "cid": result["cid"], "metadata_identity": result["metadata_identity"],
                    "mint": "", "signature": "", "trigger_mono_ns": scan_row.get("scan_mono_ns") or 0,
                    "measure_mono_ns": mono_ns, "time_ms": time_ms, "mono_ns": mono_ns,
                    "trigger_to_image_ms": (result["validated_mono_ns"] - (scan_row.get("scan_mono_ns") or result["validated_mono_ns"])) / 1e6,
                }
                for key in ("validated", "image", "status", "transport", "bytes", "total_ms",
                            "validated_mono_ns", "validated_time_ms", "kind"):
                    if key in result:
                        image_row[key] = result[key]
                self.recorder.emit(image_row)
            elif result.get("error") == "not_token_metadata":
                self.incr("not_token_metadata")
            else:
                self.incr("errors")
            self.jobs.task_done()
        conn.close()

    def close(self, grace=8):
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline and any(thread.is_alive() for thread in self.threads):
            if self.jobs.empty():
                break
            time.sleep(0.1)
        self.stop_event.set()
        for thread in self.threads:
            thread.join(timeout=2)
        time_ms, mono_ns = r276.now_row_time()
        self.recorder.emit({"type": "ipni_event", "event": "probe_end", "time_ms": time_ms,
                            "mono_ns": mono_ns, **self.stats,
                            "queue_remaining": self.jobs.qsize()})


class FanoutRecorder:
    """Forward scanner rows to the JSONL recorder and the bounded probe queue."""

    def __init__(self, recorder, probes):
        self.recorder = recorder
        self.probes = probes

    def emit(self, row):
        self.recorder.emit(row)
        if row.get("type") == "ipni_entry":
            self.probes.offer(row)


def start_want_tailer(path, recorder, probes):
    """Tail a wantsniff NDJSON file; sightings are recorded and offered to the
    probe pipeline at higher priority than entries (depth -1)."""

    def tail():
        # start from end: only fresh sightings matter for the measurement
        try:
            with open(path) as src:
                src.seek(0, 2)
                while True:
                    line = src.readline()
                    if not line:
                        time.sleep(0.2)
                        continue
                    try:
                        row = json.loads(line)
                    except (ValueError, TypeError):
                        continue
                    mh = row.get("mh") or ""
                    if len(mh) != 68 or not mh.startswith("1220"):
                        continue
                    _local_ms, mono_ns = r276.now_row_time()
                    # the fleet row carries the original sighting/validation
                    # time; using observer-local receive time would shave the
                    # merger+tail pipeline latency (~1s) off every measured lead
                    time_ms = row.get("time_ms") or _local_ms
                    if row.get("type") in ("pump_meta", "pump_image"):
                        recorder.emit({"type": row["type"], "mh": mh, "time_ms": time_ms,
                                       "mono_ns": mono_ns, "peer": row.get("peer") or "",
                                       "cid": row.get("cid") or "", "image": row.get("image") or ""})
                    else:
                        recorder.emit({"type": "want_sighting", "mh": mh, "time_ms": time_ms,
                                       "mono_ns": mono_ns, "peer": row.get("peer") or "",
                                       "want_type": row.get("want_type") or ""})
                    probes.offer({"mh": mh, "depth": -1, "channel": "wantsniff",
                                  "scan_time_ms": row.get("time_ms") or time_ms,
                                  "scan_mono_ns": mono_ns})
        except OSError:
            return

    threading.Thread(target=tail, daemon=True, name="r277-want-tailer").start()


async def run(args):
    r276.reset_output(args.out)
    recorder = r275.Recorder(args.out)
    probes = IPNIProbeRunner(recorder, workers=args.probe_workers, rate=args.probe_rate)
    fanout = FanoutRecorder(recorder, probes)
    fetcher = r275.ImageLeadFetcher(recorder)
    stop = asyncio.Event()

    def observation(source, mint="", signature="", uri="", symbol="", stage="", trust="", **extra):
        time_ms, mono_ns = r275.now_row_time()
        key = (signature + ":" + mint) if signature and mint else (mint or signature)
        row = {
            "type": "observation", "chain": "solana", "source": source, "key": key,
            "mint": mint, "signature": signature, "uri": uri, "symbol": symbol,
            "stage": stage, "trust": trust, "time_ms": time_ms, "mono_ns": mono_ns,
        }
        row.update(extra)
        recorder.emit(row)
        fetcher.observe(source, mint, signature, uri, mono_ns)

    recorder.observation = observation
    probes.start()
    if args.want_feed:
        start_want_tailer(args.want_feed, recorder, probes)
    scanner = r276.IPNIScanner(fanout, args.duration + args.scanner_tail,
                               interval=args.scan_interval, backfill_depth=args.backfill_ads,
                               steady_depth=args.steady_ads, max_pages=args.max_entry_pages)
    scanner.start()
    recorder.event("run", "start", duration=args.duration)
    tasks = []
    if args.pumpdev_wss:
        tasks.append(asyncio.create_task(r275.supervise(
            "pumpdev", lambda: r275.pumpdev_source(recorder, args.pumpdev_wss, stop), recorder, stop)))
    if args.public_solana_wss:
        tasks.append(asyncio.create_task(r275.supervise(
            "solana-logs-public", lambda: r275.logs_source(
                recorder, "solana-logs-public", args.public_solana_wss, stop), recorder, stop)))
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
        # a source task blocking in a sync read can ignore cancellation and
        # hang the gather forever — probes.close/fetcher.drain then never run
        # and drain-window validations are silently lost (seen live in R291).
        try:
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True),
                                   timeout=max(5, args.fetch_grace * 2))
        except (asyncio.TimeoutError, TimeoutError):
            pass
        scanner.join(timeout=args.scanner_tail + args.scanner_grace)
        if scanner.is_alive():
            scanner.stop()
            scanner.join(timeout=args.scanner_grace)
        probes.close(args.fetch_grace)
        await fetcher.drain(args.fetch_grace)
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
    parser.add_argument("--fetch-grace", type=positive_or_zero, default=8)
    parser.add_argument("--scan-interval", type=positive_or_zero, default=1.2)
    parser.add_argument("--backfill-ads", type=int, default=8)
    parser.add_argument("--steady-ads", type=int, default=8)
    parser.add_argument("--max-entry-pages", type=int, default=8)
    parser.add_argument("--scanner-tail", type=positive_or_zero, default=15)
    parser.add_argument("--scanner-grace", type=positive_or_zero, default=5)
    parser.add_argument("--probe-workers", type=int, default=16)
    parser.add_argument("--probe-rate", type=positive_or_zero, default=16.0)
    parser.add_argument("--want-feed", default="", help="NDJSON want rows file to tail (wantsniff output)")
    parser.add_argument("--pumpdev-wss", default="wss://pumpdev.io/ws")
    parser.add_argument("--public-solana-wss", default="wss://api.mainnet-beta.solana.com")
    parser.add_argument("--helius-api-key-env", default="HELIUS_API_KEY")
    parser.add_argument("--helius-beta-wss", default="wss://beta.helius-rpc.com/")
    parser.add_argument("--enable-preprocessed", action="store_true")
    parser.add_argument("--preprocessed-max-messages", type=int, default=0)
    parser.add_argument("--preprocessed-max-credits", type=positive_or_zero, default=0)
    args = parser.parse_args()
    if args.enable_preprocessed and not (args.preprocessed_max_messages or args.preprocessed_max_credits):
        parser.error("preprocessed requires a message or credit cap")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
