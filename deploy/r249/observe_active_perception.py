"""R249 passive active-perception timeline observer.

Concurrently records launch/chain event arrival, multi-chain Pinata IPNI entries,
and exact metadata -> image CID resolution.  It does not prefetch unknown firehose
content and does not write to any production node.
"""
import asyncio
import base64
import concurrent.futures
import email.utils
import fcntl
import hashlib
import json
import os
import queue
import re
import sys
import threading
import time
import urllib.request

import requests
import websockets

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
sys.path.insert(0, ROOT + "/fetchd/src")
import fetchd  # noqa: E402

IPNI_PROVIDER = "Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4"
IPNI_STATUS = "https://cid.contact/sync/status/" + IPNI_PROVIDER
IPNI_HOST = "https://production-epr-ipfs-ads.s3.us-east-1.amazonaws.com/"
PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
CREATE_DISCRIMINATOR = hashlib.sha256(b"event:CreateEvent").digest()[:8]
B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
MAX_PAGES = 8
MAX_BACKFILL = 12
META_BYTES = 65536
OUT = None
EMIT_LOCK = threading.Lock()


def emit(row):
    with EMIT_LOCK:
        OUT.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
        OUT.flush()


def locked_output(path):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    out = open(path, "a+", encoding="utf-8")
    try:
        fcntl.flock(out.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        out.close()
        raise SystemExit("output in use: " + path)
    out.seek(0)
    out.truncate()
    return out


def write_varint(value):
    out = bytearray()
    while True:
        byte = value & 0x7f
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def mh_key(cid):
    parsed = fetchd.decode_cid(cid or "")
    if not parsed:
        return ""
    _codec, code, digest = parsed
    return (write_varint(code) + write_varint(len(digest)) + digest).hex()


def ipfs_root(ref):
    cid, path = fetchd.split_ipfs_ref((ref or "").split("?", 1)[0].split("#", 1)[0])
    if path or not fetchd.supported_root(cid):
        return ""
    return cid


def cid_category(ref):
    cid, path = fetchd.split_ipfs_ref(ref or "")
    if cid and not path:
        return "root"
    if cid:
        return "ipfs_path"
    if (ref or "").startswith(("https://", "http://")):
        return "http"
    return "other" if ref else "empty"


def parse_last_modified(value):
    try:
        return email.utils.parsedate_to_datetime(value).timestamp()
    except Exception:
        return 0.0

IPFS_TEXT_RE = re.compile(rb"(?:Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{52,100})")


def extract_ipfs_texts(input_hex):
    """Extract plaintext CID-looking strings from EVM calldata; validation happens later."""
    if not isinstance(input_hex, str) or not input_hex.startswith("0x"):
        return []
    try:
        raw = bytes.fromhex(input_hex[2:])
    except ValueError:
        return []
    out = []
    for match in IPFS_TEXT_RE.finditer(raw):
        try:
            text = match.group().decode("ascii")
        except UnicodeDecodeError:
            continue
        if fetchd.decode_cid(text) and text not in out:
            out.append(text)
    return out



def read_varint(buf, pos):
    value = shift = 0
    while True:
        if pos >= len(buf) or shift > 63:
            raise ValueError("varint")
        byte = buf[pos]
        pos += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value, pos
        shift += 7


def pb_fields(buf):
    pos = 0
    while pos < len(buf):
        tag, pos = read_varint(buf, pos)
        if tag & 7 == 0:
            value, pos = read_varint(buf, pos)
        elif tag & 7 == 2:
            size, pos = read_varint(buf, pos)
            if pos + size > len(buf):
                raise ValueError("truncated")
            value = buf[pos:pos + size]
            pos += size
        else:
            raise ValueError("wire")
        yield tag >> 3, value


def inline_unixfs(block):
    """Return data inlined in a single small UnixFS PB block, or empty bytes."""
    try:
        node_data = None
        for field, value in pb_fields(block):
            if field == 2:
                return b""
            if field == 1:
                node_data = value
        if node_data is None:
            return b""
        props = dict(pb_fields(node_data))
        if props.get(1) not in (0, 2):
            return b""
        data = props.get(2, b"")
        return data if isinstance(data, bytes) else b""
    except (ValueError, TypeError, IndexError, OverflowError):
        return b""


def metadata_json(data):
    for candidate in (data, inline_unixfs(data)):
        if not candidate.lstrip().startswith(b"{"):
            continue
        try:
            obj = json.loads(candidate.decode("utf-8"))
        except (ValueError, UnicodeDecodeError, RecursionError):
            continue
        if isinstance(obj, dict):
            return obj, candidate is not data
    return None, False


def b58encode(raw):
    num = int.from_bytes(raw, "big")
    out = ""
    while num:
        num, idx = divmod(num, 58)
        out = B58[idx] + out
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (out or "1")


def decode_create_event(raw):
    if raw[:8] != CREATE_DISCRIMINATOR:
        return None
    pos = 8
    field = b""
    for _ in range(3):
        if pos + 4 > len(raw):
            return None
        size = int.from_bytes(raw[pos:pos + 4], "little")
        pos += 4
        if size > 4096 or pos + size > len(raw):
            return None
        field = raw[pos:pos + size]
        pos += size
    if pos + 32 > len(raw):
        return None
    mint = b58encode(raw[pos:pos + 32])
    try:
        uri = field.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return mint, uri


class MetadataFetcher:
    def __init__(self, workers=4):
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=workers)
        self.seen = set()
        self.lock = threading.Lock()
        self.session_local = threading.local()

    def submit(self, chain, token, cid):
        if not cid:
            return
        with self.lock:
            if cid in self.seen:
                return
            self.seen.add(cid)
        self.pool.submit(self.fetch, chain, token, cid)

    def session(self):
        session = getattr(self.session_local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update({"User-Agent": "ipfs-accelerator-lab/1"})
            self.session_local.session = session
        return session

    def fetch(self, chain, token, cid):
        started = time.time()
        row = {"kind": "metadata", "t": started, "chain": chain, "token": token,
               "metadata_cid": cid, "metadata_mh": mh_key(cid)}
        parsed = fetchd.decode_cid(cid)
        urls = [
            ("pinata-v3-raw", "https://gateway-v3.pinata.cloud/ipfs/" + cid + "?format=raw"),
            ("filebase-raw", "https://ipfs.filebase.io/ipfs/" + cid + "?format=raw"),
            ("filebase", "https://ipfs.filebase.io/ipfs/" + cid),
        ]
        try:
            for transport, url in urls:
                try:
                    response = self.session().get(
                        url,
                        timeout=(2, 4),
                        stream=True,
                        headers={"Accept": "application/vnd.ipld.raw", "Range": "bytes=0-65535"},
                    )
                    status = response.status_code
                    data = b""
                    if status in (200, 206):
                        response.raw.decode_content = True
                        data = response.raw.read(META_BYTES + 1)
                    response.close()
                except Exception as exc:
                    row.setdefault("attempts", []).append({"transport": transport, "error": type(exc).__name__})
                    continue
                attempt = {"transport": transport, "status": status, "bytes": len(data)}
                row.setdefault("attempts", []).append(attempt)
                if status not in (200, 206) or not data or len(data) > META_BYTES:
                    continue
                obj, inline = metadata_json(data)
                if obj is None:
                    continue
                image_ref = obj.get("image") or ""
                image_cid = ipfs_root(image_ref)
                row.update({
                    "status": "ok",
                    "done_t": time.time(),
                    "ms": round((time.time() - started) * 1000, 2),
                    "inline_unixfs": inline,
                    "hash_verified": bool(parsed and fetchd.verify_block(parsed, data)),
                    "image_ref_kind": cid_category(image_ref),
                    "image_cid": image_cid,
                    "image_mh": mh_key(image_cid),
                    "name_len": len(obj.get("name") or ""),
                    "symbol_len": len(obj.get("symbol") or ""),
                })
                emit(row)
                return
            row.update({"status": "failed", "done_t": time.time(),
                        "ms": round((time.time() - started) * 1000, 2)})
            emit(row)
        except Exception as exc:
            row.update({"status": "error", "error": type(exc).__name__, "done_t": time.time()})
            emit(row)


def collect_status_ads(obj):
    found = []
    processing = obj.get("Processing") or {}
    if processing.get("CurrentAd"):
        found.append((processing["CurrentAd"], "processing", processing))
    for section in ("ScanHistory", "ProcessingHistory"):
        for hist in obj.get(section) or []:
            for field in ("HeadAd", "CurrentAd"):
                if hist.get(field):
                    found.append((hist[field], section + "." + field, hist))
    return found


def ipni_json(session, key):
    if not re.fullmatch(r"baguqeera[a-z2-7]{52}", key):
        raise ValueError("link")
    response = session.get(IPNI_HOST + key, timeout=5)
    response.raise_for_status()
    data = response.content
    if len(data) > 1048576 or not fetchd.verify_block(fetchd.decode_cid(key), data):
        raise ValueError("object")
    return json.loads(data), response.headers.get("Last-Modified", "")


def scan_ad(key, seen_at, source, status_info, stop, scanned, scanned_lock, depth=0):
    with scanned_lock:
        previous_depth = scanned.get(key)
        if previous_depth is not None and previous_depth <= depth:
            return
        scanned[key] = depth
    rediscovered = previous_depth is not None
    session = requests.Session()
    session.headers.update({"User-Agent": "ipfs-accelerator-lab/1"})
    try:
        ad, lastmod = ipni_json(session, key)
        entries_key = (ad.get("Entries") or {}).get("/", "")
        prev = (ad.get("PreviousID") or {}).get("/", "")
        if not rediscovered:
            emit({"kind": "scan_ad", "t": seen_at, "ad": key, "source": source,
                  "provider": ad.get("Provider"), "last_modified": lastmod,
                  "last_modified_ts": parse_last_modified(lastmod), "entries": entries_key,
                  "prev": prev, "remove": bool(ad.get("IsRm")), "depth": depth,
                  "status_start": status_info.get("StartTime"), "status_end": status_info.get("EndTime"),
                  "status_ads_scanned": status_info.get("AdsScanned")})
            for page_no in range(MAX_PAGES):
                if not entries_key or stop.is_set():
                    break
                page, page_lm = ipni_json(session, entries_key)
                hashes = [base64.b64decode(item["/"]["bytes"] + "===").hex()
                          for item in page.get("Entries") or []]
                emit({"kind": "scan_page", "t": time.time(), "ad": key, "entries": entries_key,
                      "page": page_no, "n": len(hashes), "mh": hashes,
                      "last_modified": page_lm, "last_modified_ts": parse_last_modified(page_lm),
                      "depth": depth})
                entries_key = (page.get("Next") or {}).get("/")
        if prev and depth < MAX_BACKFILL and not stop.is_set():
            scan_ad(prev, time.time(), source + "/prev", status_info, stop, scanned, scanned_lock, depth + 1)
    except Exception as exc:
        emit({"kind": "scan_ad_error", "t": seen_at, "ad": key,
              "error": type(exc).__name__, "detail": str(exc)[:100], "depth": depth})


def scan_entries(seconds, stop):
    session = requests.Session()
    session.headers.update({"User-Agent": "ipfs-accelerator-lab/1"})
    seen = set()
    scanned = {}
    scanned_lock = threading.Lock()
    end = time.monotonic() + seconds
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        while time.monotonic() < end and not stop.is_set():
            try:
                response = session.get(IPNI_STATUS, timeout=4)
                if response.status_code != 200:
                    emit({"kind": "status_error", "t": time.time(),
                          "error": "http_" + str(response.status_code)})
                    stop.wait(10 if response.status_code == 429 else 1)
                    continue
                for key, source, status_info in collect_status_ads(response.json()):
                    if key in seen:
                        continue
                    seen.add(key)
                    pool.submit(scan_ad, key, time.time(), source, status_info, stop, scanned, scanned_lock)
            except Exception as exc:
                emit({"kind": "status_error", "t": time.time(),
                      "error": type(exc).__name__, "detail": str(exc)[:100]})
            stop.wait(1)
    emit({"kind": "scan_end", "t": time.time(), "status_ads": len(seen), "scanned_ads": len(scanned)})


def submit_event(meta_fetcher, chain, source, token, metadata_ref, **extra):
    cid = ipfs_root(metadata_ref)
    row = {"kind": "event", "t": time.time(), "chain": chain, "source": source,
           "token": token, "metadata_cid": cid, "metadata_mh": mh_key(cid),
           "metadata_ref_kind": cid_category(metadata_ref)}
    row.update(extra)
    emit(row)
    if cid:
        meta_fetcher.submit(chain, token, cid)


async def reconnecting(name, end, factory):
    while time.monotonic() < end:
        try:
            await factory(end)
        except Exception as exc:
            emit({"kind": "feed_error", "t": time.time(), "source": name,
                  "error": type(exc).__name__, "detail": str(exc)[:120]})
        if time.monotonic() < end:
            await asyncio.sleep(2)


async def watch_pump(source, url, end, meta_fetcher):
    async with websockets.connect(url, open_timeout=8, ping_interval=20,
                                  ping_timeout=20, max_size=2 << 20) as ws:
        await ws.send(json.dumps({"method": "subscribeNewToken"}))
        emit({"kind": "feed_connected", "t": time.time(), "chain": "solana", "source": source})
        while time.monotonic() < end:
            raw = await asyncio.wait_for(ws.recv(), timeout=max(1, end - time.monotonic()))
            try:
                event = json.loads(raw)
            except ValueError:
                continue
            data = event.get("data") if isinstance(event.get("data"), dict) else event
            if not isinstance(data, dict) or data.get("txType") not in (None, "create"):
                continue
            mint = data.get("mint") or data.get("token") or ""
            uri = data.get("uri") or data.get("metadataUri") or data.get("metadata_uri") or ""
            if not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", mint):
                continue
            submit_event(meta_fetcher, "solana", source, mint, uri,
                         tx=data.get("signature") or data.get("txHash") or "",
                         symbol=data.get("symbol") or "")


async def watch_solana_chain(source, url, end, meta_fetcher):
    async with websockets.connect(url, open_timeout=8, max_size=1048576) as ws:
        await ws.send(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
            "params": [{"mentions": [PUMP_PROGRAM]}, {"commitment": "processed"}],
        }))
        ack = json.loads(await asyncio.wait_for(ws.recv(), 8))
        if "result" not in ack:
            raise ValueError("subscription rejected")
        subscription = ack["result"]
        emit({"kind": "feed_connected", "t": time.time(), "chain": "solana", "source": source})
        emitted = set()
        while time.monotonic() < end:
            raw = await asyncio.wait_for(ws.recv(), timeout=max(1, end - time.monotonic()))
            msg = json.loads(raw)
            params = msg.get("params") or {}
            if params.get("subscription") != subscription:
                continue
            result = params.get("result") or {}
            value = result.get("value") or {}
            if value.get("err") is not None:
                continue
            stack = []
            for line in value.get("logs") or []:
                if line.startswith("Program ") and " invoke [" in line:
                    stack.append(line.split()[1])
                elif stack and (line == "Program " + stack[-1] + " success"
                                or line.startswith("Program " + stack[-1] + " failed:")):
                    stack.pop()
                elif stack and stack[-1] == PUMP_PROGRAM and line.startswith("Program data: "):
                    try:
                        decoded = decode_create_event(base64.b64decode(line[14:], validate=True))
                    except ValueError:
                        continue
                    if decoded:
                        mint, uri = decoded
                        dedupe_key = (value.get("signature") or "", mint)
                        if dedupe_key in emitted:
                            continue
                        emitted.add(dedupe_key)
                        submit_event(meta_fetcher, "solana", source, mint, uri,
                                     tx=value.get("signature") or "",
                                     slot=(result.get("context") or {}).get("slot"))


async def watch_bsc_logs(source, url, end, meta_fetcher):
    async with websockets.connect(url, open_timeout=10, max_size=2 << 20) as ws:
        async def call(idx, method, params):
            await ws.send(json.dumps({"jsonrpc": "2.0", "id": idx, "method": method, "params": params}))
            msg = json.loads(await asyncio.wait_for(ws.recv(), 10))
            if msg.get("id") != idx or "result" not in msg:
                raise ValueError("rpc rejected")
            return msg["result"]

        if int(await call(1, "eth_chainId", []), 16) != 56:
            raise ValueError("wrong chain")
        subscription = await call(2, "eth_subscribe", [
            "logs", {"address": fetchd.FLAP_PORTAL, "topics": [fetchd.FLAP_TOPIC0]},
        ])
        emit({"kind": "feed_connected", "t": time.time(), "chain": "bsc", "source": source})
        while time.monotonic() < end:
            raw = await asyncio.wait_for(ws.recv(), timeout=max(1, end - time.monotonic()))
            msg = json.loads(raw)
            if msg.get("method") != "eth_subscription":
                continue
            params = msg.get("params") or {}
            if params.get("subscription") != subscription:
                continue
            event = params.get("result") or {}
            cand = fetchd.flap_candidate_from_log(event)
            if cand:
                submit_event(meta_fetcher, "bsc", source, cand.token, cand.metadata_ref,
                             tx=event.get("transactionHash") or "",
                             block_number=int(event.get("blockNumber", "0x0"), 16),
                             log_index=int(event.get("logIndex", "0x0"), 16),
                             chain_event_ts=cand.event_ts,
                             symbol=cand.symbol or "")


async def watch_bsc_pending(source, url, end, meta_fetcher):
    async with websockets.connect(url, open_timeout=10, max_size=4 << 20) as ws:
        await ws.send(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "eth_subscribe",
            "params": ["newPendingTransactions", True],
        }))
        ack = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if "result" not in ack:
            raise ValueError("pending subscription rejected")
        subscription = ack["result"]
        emit({"kind": "feed_connected", "t": time.time(), "chain": "bsc", "source": source})
        seen_tx = set()
        total = flap = matched = rx_bytes = 0
        started = last_report = time.time()
        while time.monotonic() < end:
            raw = await asyncio.wait_for(ws.recv(), timeout=max(1, end - time.monotonic()))
            rx_bytes += len(raw)
            msg = json.loads(raw)
            params = msg.get("params") or {}
            if params.get("subscription") != subscription:
                continue
            tx = params.get("result") or {}
            if not isinstance(tx, dict):
                continue
            total += 1
            txhash = tx.get("hash") or ""
            if txhash in seen_tx:
                continue
            seen_tx.add(txhash)
            direct_to_portal = (tx.get("to") or "").lower() == fetchd.FLAP_PORTAL.lower()
            if direct_to_portal:
                flap += 1
            input_hex = tx.get("input") or ""
            cids = extract_ipfs_texts(input_hex)
            if cids:
                matched += 1
                row = {"kind": "pending_candidate", "t": time.time(), "chain": "bsc",
                       "source": source, "tx": txhash, "metadata_cids": cids,
                       "metadata_mhs": [mh_key(cid) for cid in cids],
                       "to": tx.get("to"), "direct_to_portal": direct_to_portal,
                       "method": input_hex[:10], "input_bytes": max(0, len(input_hex) // 2 - 1)}
                emit(row)
                meta_fetcher.submit("bsc", "pending:" + txhash, cids[0])
            now = time.time()
            if now - last_report >= 30:
                emit({"kind": "pending_progress", "t": now, "source": source,
                      "elapsed_s": round(now - started, 2), "tx_rows": total,
                      "rx_bytes": rx_bytes, "rx_mbps": round(rx_bytes * 8 / max(1, now - started) / 1e6, 3),
                      "flap_tx": flap, "plaintext_cid_tx": matched,
                      "seen_tx": len(seen_tx)})
                last_report = now



async def watch_shrine(end, meta_fetcher):
    url = fetchd.SHRINE_BNB_WS
    source = "shrine-bnb"
    async with websockets.connect(url, open_timeout=10, max_size=2 << 20) as ws:
        emit({"kind": "feed_connected", "t": time.time(), "chain": "bsc", "source": source})
        while time.monotonic() < end:
            raw = await asyncio.wait_for(ws.recv(), timeout=max(1, end - time.monotonic()))
            try:
                event = json.loads(raw)
            except ValueError:
                continue
            cand = fetchd.shrine_candidate(event, allow_hint=True)
            if cand and cand.metadata_ref:
                submit_event(meta_fetcher, "bsc", source, cand.token, cand.metadata_ref,
                             tx=cand.event_key if len(cand.event_key or "") == 66 else "",
                             chain_event_ts=cand.event_ts,
                             symbol=cand.symbol or "")


async def run(seconds, outpath):
    global OUT
    OUT = locked_output(outpath)
    meta_fetcher = MetadataFetcher()
    stop = threading.Event()
    scan_thread = threading.Thread(target=scan_entries, args=(seconds, stop), daemon=True)
    scan_thread.start()
    end = time.monotonic() + seconds
    emit({"kind": "start", "t": time.time(), "seconds": seconds})
    def task(name, factory):
        return asyncio.create_task(reconnecting(name, end, factory))

    tasks = [
        task("pumpdev", lambda e: watch_pump(
            "pumpdev", "wss://pumpdev.io/ws", e, meta_fetcher)),
        task("pumpportal", lambda e: watch_pump(
            "pumpportal", "wss://pumpportal.fun/api/data", e, meta_fetcher)),
        task("solana-logs-mainnet", lambda e: watch_solana_chain(
            "solana-logs-mainnet", "wss://api.mainnet-beta.solana.com", e, meta_fetcher)),
        task("bsc-wss-publicnode", lambda e: watch_bsc_logs(
            "bsc-wss-publicnode", "wss://bsc-rpc.publicnode.com", e, meta_fetcher)),
        task("bsc-wss-drpc", lambda e: watch_bsc_logs(
            "bsc-wss-drpc", "wss://bsc.drpc.org", e, meta_fetcher)),
        task("bsc-pending-publicnode", lambda e: watch_bsc_pending(
            "bsc-pending-publicnode", "wss://bsc-rpc.publicnode.com", e, meta_fetcher)),
        task("shrine-bnb", lambda e: watch_shrine(e, meta_fetcher)),
    ]
    try:
        await asyncio.sleep(seconds)
    finally:
        stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        scan_thread.join(timeout=20)
        meta_fetcher.pool.shutdown(wait=True, cancel_futures=False)
        emit({"kind": "end", "t": time.time()})
        OUT.close()


def main():
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 600
    outpath = sys.argv[2] if len(sys.argv) > 2 else "runs/r249/active-perception.jsonl"
    asyncio.run(run(seconds, outpath))


if __name__ == "__main__":
    main()
