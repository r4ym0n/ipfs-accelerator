#!/usr/bin/env python3
"""Measure whether BSC block calldata can expose Flap metadata before logsSubscribe."""
import argparse
import asyncio
import json
import re
import sys
import time
from pathlib import Path

import aiohttp
import websockets

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "services" / "fetchd" / "src"))
import fetchd  # noqa: E402

PORTAL = fetchd.FLAP_PORTAL.lower()
TOPIC0 = fetchd.FLAP_TOPIC0
CID_RE = re.compile(r"(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{20,100})")
PRINTABLE = set(range(32, 127))


def now():
    return time.time()


def cid_from_text(text):
    for match in CID_RE.finditer(text or ""):
        cid = match.group(1)
        if fetchd.supported_root(cid):
            return cid
    return ""


def abi_strings(input_hex):
    try:
        raw = bytes.fromhex(input_hex.removeprefix("0x"))
    except (TypeError, ValueError):
        return
    body = raw[4:]
    for pos in range(0, len(body) - 32, 32):
        size = int.from_bytes(body[pos:pos + 32], "big")
        if not 10 <= size <= 2048 or pos + 32 + size > len(body):
            continue
        data = body[pos + 32:pos + 32 + size]
        if data and sum(b in PRINTABLE for b in data) / len(data) > 0.95:
            try:
                yield data.decode("utf-8"), pos
            except UnicodeDecodeError:
                continue


def decode_xor_wrapper_string(data, key):
    """Decode the alternating wrapper string observed in 0xf752ef6c calldata.

    The wire form leaves bytes 0-7 plain, then XORs 20 bytes with the target
    contract address in every following 32-byte chunk; the remaining 12 bytes
    in each chunk stay plain. This is a measurement decoder validated against
    confirmed logs, not an assumption that the encoded value is chain truth.
    """
    out = bytearray(data)
    for chunk in range(8, len(out), 32):
        size = min(20, len(out) - chunk)
        for idx in range(size):
            out[chunk + idx] ^= key[idx]
    return bytes(out)


def extract_xor_wrapper_cid(input_hex, to):
    try:
        raw = bytes.fromhex(input_hex.removeprefix("0x"))
        key = bytes.fromhex(to.removeprefix("0x"))
    except (TypeError, ValueError):
        return None
    if len(key) != 20:
        return None
    for pos in range(0, len(raw) - 59):
        if raw[pos] != 59 or not raw[pos + 1:pos + 8].startswith(b"bafkrei"):
            continue
        decoded = decode_xor_wrapper_string(raw[pos + 1:pos + 60], key)
        try:
            text = decoded.decode("ascii")
        except UnicodeDecodeError:
            continue
        cid = cid_from_text(text)
        if cid == text:
            return dict(meta_cid=cid, meta_text=text, string_offset=pos + 1,
                        extractor="xor-address-scan", extra_cids=0)
    return None


def extract_meta_cid(input_hex, to=""):
    """Extract an IPFS CID from direct or wrapper Flap calldata.

    This intentionally handles bare CIDs and gateway URLs without assuming the
    full Flap ABI layout. It is a measurement extractor, not a production ABI decoder.
    """
    found = []
    for text, pos in abi_strings(input_hex) or []:
        cid = cid_from_text(text)
        if cid and cid not in [x[0] for x in found]:
            found.append((cid, text, pos))
    if found:
        cid, text, pos = found[0]
        return dict(meta_cid=cid, meta_text=text[:300], string_offset=pos,
                    extractor="abi-string-scan", extra_cids=len(found) - 1)
    return extract_xor_wrapper_cid(input_hex, to)


def log_meta_cid(ev):
    cand = fetchd.flap_candidate_from_log(ev)
    if not cand:
        return None, None
    return cid_from_text(cand.metadata_ref), cand


class Jsonl:
    def __init__(self, path):
        self.path = path
        self.lock = asyncio.Lock()
        path.parent.mkdir(parents=True, exist_ok=True)

    async def write(self, row):
        row = dict(row)
        row.setdefault("ts", now())
        async with self.lock:
            with self.path.open("a") as fh:
                fh.write(json.dumps(row, separators=(",", ":")) + "\n")


async def rpc(session, url, method, params, timeout=10):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    started = now()
    async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=timeout)) as res:
        body = await res.read()
    data = json.loads(body)
    if data.get("error"):
        raise RuntimeError(str(data["error"])[:200])
    return data.get("result"), len(body), (now() - started) * 1000


async def probe_image(out, session, tx_hash, meta_cid, image_cid, base_ts):
    url = "https://flap.mypinata.cloud/ipfs/" + image_cid
    started = now()
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as res:
            body = await res.content.read(256 * 1024)
            status = res.status
            content_type = res.headers.get("content-type", "")
    except Exception as exc:  # noqa: BLE001
        status, body, content_type = 0, b"", type(exc).__name__
    await out.write(dict(type="probe_image", tx_hash=tx_hash, meta_cid=meta_cid,
                         image_cid=image_cid, attempt=0, status=status,
                         latency_ms=round((now() - started) * 1000, 3),
                         since_calldata_ms=round((now() - base_ts) * 1000, 3),
                         bytes=len(body), content_type=content_type[:80]))


async def probe_meta(out, session, tx_hash, meta_cid, base_ts):
    url = "https://flap.mypinata.cloud/ipfs/" + meta_cid
    image_cid = ""
    for attempt, delay in enumerate((0, 1, 3)):
        if delay:
            await asyncio.sleep(delay)
        started = now()
        body = b""
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as res:
                body = await res.content.read(1024 * 1024)
                status = res.status
                error = ""
        except Exception as exc:  # noqa: BLE001
            status, error = 0, type(exc).__name__
        if status == 200 and body:
            try:
                meta = json.loads(body)
                image_cid = cid_from_text(str(meta.get("image") or ""))
            except (ValueError, TypeError):
                pass
        await out.write(dict(type="probe_meta", tx_hash=tx_hash, meta_cid=meta_cid,
                             attempt=attempt, status=status,
                             latency_ms=round((now() - started) * 1000, 3),
                             since_calldata_ms=round((now() - base_ts) * 1000, 3),
                             bytes=len(body), image_cid=image_cid, error=error))
        if status == 200:
            break
    if image_cid:
        await probe_image(out, session, tx_hash, meta_cid, image_cid, base_ts)


async def scan_block(out, session, source, rpc_url, number, head_seen_ts, probed, probe_tasks):
    started = now()
    try:
        block, nbytes, rpc_ms = await rpc(session, rpc_url, "eth_getBlockByNumber", [hex(number), True], timeout=12)
    except Exception as exc:  # noqa: BLE001
        await out.write(dict(type="block_error", source=source, number=number,
                             error=type(exc).__name__, since_head_ms=round((now() - head_seen_ts) * 1000, 3)))
        return
    if not block:
        await out.write(dict(type="block_error", source=source, number=number, error="empty_block",
                             since_head_ms=round((now() - head_seen_ts) * 1000, 3)))
        return
    txs = block.get("transactions") or []
    done = now()
    await out.write(dict(type="block_rx", source=source, number=number,
                         block_hash=block.get("hash"), bytes=nbytes, tx_count=len(txs),
                         rpc_ms=round(rpc_ms, 3),
                         since_head_ms=round((done - head_seen_ts) * 1000, 3)))
    for tx in txs:
        input_hex = tx.get("input") or "0x"
        to = (tx.get("to") or "").lower()
        direct = to == PORTAL
        extracted = extract_meta_cid(input_hex, to)
        if not direct and len(input_hex) <= 10 and not extracted:
            continue
        row = dict(type="tx_scan", source=source, number=number, tx_hash=tx.get("hash"),
                   to=to, selector=input_hex[:10], direct_portal=direct,
                   input_bytes=max(0, (len(input_hex) - 2) // 2),
                   since_head_ms=round((done - head_seen_ts) * 1000, 3),
                   calldata_ts=done)
        if extracted:
            row.update(extracted)
            key = extracted["meta_cid"]
            if key not in probed:
                probed.add(key)
                probe_tasks.append(asyncio.create_task(probe_meta(out, session, tx.get("hash"), key, done)))
        await out.write(row)


async def endpoint_worker(name, wss_url, rpc_url, out, session, stats, pending_seen, stop_at, enable_pending, background):
    backoff = 2
    while now() < stop_at:
        try:
            async with websockets.connect(wss_url, ping_interval=20, ping_timeout=20,
                                          max_size=8 * 1024 * 1024) as ws:
                subs = {}
                async def subscribe(idx, method, params):
                    await ws.send(json.dumps({"jsonrpc": "2.0", "id": idx, "method": "eth_subscribe",
                                              "params": [method, *params]}))
                await subscribe(1, "newHeads", [])
                await subscribe(2, "logs", [{"address": fetchd.FLAP_PORTAL, "topics": [TOPIC0]}])
                if enable_pending:
                    await subscribe(3, "newPendingTransactions", [])
                pending_ack = {1: "newHeads", 2: "logs", 3: "pending"}
                probed = set()
                async for raw in ws:
                    stats[name]["ws_bytes"] += len(raw.encode() if isinstance(raw, str) else raw)
                    msg = json.loads(raw)
                    if "id" in msg:
                        label = pending_ack.get(msg["id"])
                        if label:
                            if "result" in msg:
                                subs[msg["result"]] = label
                                await out.write(dict(type="subscribed", source=name, subscription=label,
                                                     subscription_id=msg["result"]))
                            else:
                                await out.write(dict(type="subscription_error", source=name,
                                                     subscription=label, error=str(msg.get("error"))[:240]))
                        continue
                    params = msg.get("params") or {}
                    label = subs.get(params.get("subscription"))
                    result = params.get("result")
                    if label == "newHeads" and isinstance(result, dict):
                        number = int(result.get("number", "0x0"), 16)
                        seen = now()
                        await out.write(dict(type="head", source=name, number=number,
                                             block_hash=result.get("hash")))
                        scan = asyncio.create_task(scan_block(out, session, name, rpc_url, number, seen, probed, background))
                        background.append(scan)
                        background[:] = [t for t in background if not t.done()]
                    elif label == "logs" and isinstance(result, dict):
                        meta_cid, cand = log_meta_cid(result)
                        if cand:
                            await out.write(dict(type="log", source=name, tx_hash=result.get("transactionHash"),
                                                 log_index=result.get("logIndex"), number=int(result.get("blockNumber", "0x0"), 16),
                                                 token=cand.token, symbol=cand.symbol,
                                                 meta_ref=cand.metadata_ref, meta_cid=meta_cid or ""))
                    elif label == "pending" and isinstance(result, str):
                        pending_seen.setdefault(result.lower(), (name, now()))
                        stats[name]["pending_count"] += 1
        except Exception as exc:  # noqa: BLE001
            await out.write(dict(type="endpoint_error", source=name, error=type(exc).__name__,
                                 detail=str(exc)[:200]))
            await asyncio.sleep(backoff)
            backoff = min(15, backoff * 2)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=600)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--pending", action="store_true")
    ap.add_argument("--sources", default="publicnode,drpc")
    args = ap.parse_args()
    out = Jsonl(args.out)
    stop_at = now() + args.seconds
    available = {
        "publicnode": ("publicnode", "wss://bsc-rpc.publicnode.com", "https://bsc-rpc.publicnode.com"),
        "drpc": ("drpc", "wss://bsc.drpc.org", "https://bsc.drpc.org"),
    }
    endpoints = [available[name] for name in (x.strip() for x in args.sources.split(",")) if name in available]
    if not endpoints:
        raise SystemExit("no valid sources")
    stats = {name: dict(ws_bytes=0, pending_count=0) for name, _, _ in endpoints}
    pending_seen = {}
    timeout = aiohttp.ClientTimeout(total=15)
    background = []
    async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": "ipfs-accelerator-r254"}) as session:
        workers = [asyncio.create_task(endpoint_worker(name, wss, rpc, out, session, stats,
                                                       pending_seen, stop_at, args.pending, background))
                   for name, wss, rpc in endpoints]
        await asyncio.sleep(args.seconds)
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        if background:
            await asyncio.gather(*list(background), return_exceptions=True)
        flap_txs = set()
        if args.out.exists():
            with args.out.open() as fh:
                for line in fh:
                    try:
                        row = json.loads(line)
                    except ValueError:
                        continue
                    if row.get("type") == "log" and row.get("tx_hash"):
                        flap_txs.add(row["tx_hash"].lower())
        witnesses = {k: v for k, v in pending_seen.items() if k in flap_txs}
        await out.write(dict(type="window_end", stats=stats,
                             pending_unique=len(pending_seen), pending_witnesses=len(witnesses)))
        pending_path = args.out.with_name("pending_seen.json")
        pending_path.write_text(json.dumps({k: dict(source=v[0], ts=v[1]) for k, v in witnesses.items()}, separators=(",", ":")))


if __name__ == "__main__":
    asyncio.run(main())
