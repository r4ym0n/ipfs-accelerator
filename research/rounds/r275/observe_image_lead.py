#!/usr/bin/env python3
"""R275 non-invasive Solana intake/image-CID lead observer.

Records arrival time of pump.fun creation signals from launchpad, standard Solana
WebSocket, Helius LaserStream WebSocket, and optional paid pre-execution feeds.
For each first-use IPFS metadata CID it independently times metadata validation
and image-CID extraction when triggered by the earliest source, PumpDev, and the
public Solana WebSocket. It never writes to IPFS and never logs API keys.
"""
import argparse
import asyncio
import base64
import json
import os
import queue
import sys
import threading
import time
import urllib.parse
import urllib.request

import websockets

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")

from fetchd_core import (CODEC_DAG_PB, CODEC_RAW, PUMP_PROGRAM, b58encode, car_blocks,
                         cid_identity_key, dag_pb_links, decode_cid, endpoint_authority, pb_fields,
                         pump_create_events_from_logs, split_ipfs_ref, verify_block,
                         verify_car)  # noqa: E402
from fetchd_solana_tx import (TxParseError, UnsupportedTxVersion, create_instruction_filters,
                              extract_pump_creates_from_wire_tx)  # noqa: E402

PUMP_MINT_AUTHORITY = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"


def now_row_time():
    return time.time() * 1000, time.monotonic_ns()


class Recorder:
    def __init__(self, path):
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.out = open(path, "a", encoding="utf-8")
        self.seq = 0
        self.lock = threading.Lock()

    def emit(self, row):
        with self.lock:
            self.seq += 1
            row = dict(row)
            row["seq"] = self.seq
            self.out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
            self.out.flush()

    def observation(self, source, mint="", signature="", uri="", symbol="", stage="", trust="", **extra):
        time_ms, mono_ns = now_row_time()
        key = (signature + ":" + mint) if signature and mint else (mint or signature)
        row = {
            "type": "observation", "chain": "solana", "source": source, "key": key,
            "mint": mint, "signature": signature, "uri": uri, "symbol": symbol,
            "stage": stage, "trust": trust, "time_ms": time_ms, "mono_ns": mono_ns,
        }
        row.update(extra)
        self.emit(row)

    def event(self, source, event, **extra):
        time_ms, mono_ns = now_row_time()
        row = {"type": "source_event", "source": source, "event": event,
               "time_ms": time_ms, "mono_ns": mono_ns}
        row.update(extra)
        self.emit(row)

    def frame(self, source, signature="", slot=0, status="", tx_bytes=0, parse_status="", **extra):
        time_ms, mono_ns = now_row_time()
        row = {"type": "frame", "source": source, "signature": signature, "slot": slot,
               "status": status, "tx_bytes": tx_bytes, "parse_status": parse_status,
               "time_ms": time_ms, "mono_ns": mono_ns}
        row.update(extra)
        self.emit(row)

    def close(self):
        self.out.close()


def unixfs_file_data(blocks, root, max_bytes=16384):
    """Extract a small UnixFS file from already hash-verified CAR blocks."""
    by_cid = dict(blocks)

    def walk(cid, depth):
        if depth > 8:
            raise ValueError("unixfs_depth")
        data = by_cid.get(cid)
        if data is None:
            raise ValueError("unixfs_missing")
        if cid[0] == CODEC_RAW:
            return data
        if cid[0] != CODEC_DAG_PB:
            raise ValueError("unixfs_codec")
        node_data = b""
        chunks = []
        for field, wire, value in pb_fields(data):
            if field == 1 and wire == 2:
                node_data = value
        if node_data:
            for field, wire, value in pb_fields(node_data):
                if field == 2 and wire == 2:
                    chunks.append(value)
        for link in dag_pb_links(data):
            chunks.append(walk(link, depth + 1))
        out = b"".join(chunks)
        if len(out) > max_bytes:
            raise ValueError("unixfs_size")
        return out

    return walk(root, 0)


def pb_varint(n):
    out = b""
    while True:
        byte = n & 0x7f
        n >>= 7
        out += bytes([byte | (0x80 if n else 0)])
        if not n:
            return out


def small_unixfs_node(content):
    """Canonical single-block UnixFS file wrapper used by small metadata objects."""
    unixfs = b"\x08\x02" + b"\x12" + pb_varint(len(content)) + content + b"\x18" + pb_varint(len(content))
    return b"\x0a" + pb_varint(len(unixfs)) + unixfs


def single_block_unixfs_content(block):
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


def fetch_verified_metadata(cid, timeout=8, max_bytes=16384):
    """Fetch and validate a small metadata object without writing it to IPFS."""
    parsed = decode_cid(cid)
    if not parsed:
        return {"error": "bad_cid"}
    start_ns = time.monotonic_ns()
    codec = parsed[0]
    if codec not in (CODEC_RAW, CODEC_DAG_PB):
        return {"error": "unsupported_codec", "codec": codec}
    endpoints = (
        ("https://gateway-v3.pinata.cloud/ipfs/", True),
        ("https://pump.mypinata.cloud/ipfs/", False),
        ("https://ipfs.filebase.io/ipfs/", False),
        ("https://gateway.pinata.cloud/ipfs/", False),
    )
    results = queue.Queue()

    def one(host, raw_block):
        url = host + cid + ("?format=raw" if raw_block else "")
        status = 0
        transport_error = ""
        body = b""
        headers = {"User-Agent": "ipfs-accelerator-r275/2"}
        if raw_block:
            headers["Accept"] = "application/vnd.ipld.raw"
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as response:
                status = response.status
                body = response.read(max_bytes + 256 * 1024 + 1)
        except Exception as exc:  # noqa: BLE001
            transport_error = type(exc).__name__ + ":" + str(exc)[:100]
            status = getattr(exc, "code", 0) or 0
        results.put({
            "host": urllib.parse.urlsplit(host).hostname or host, "status": status,
            "transport_error": transport_error, "body": body, "raw_block": raw_block,
            "elapsed_ms": (time.monotonic_ns() - start_ns) / 1e6,
        })

    def validate(item):
        body = item["body"]
        if item["status"] != 200 or not body:
            return None, "", item["transport_error"] or "http_status"
        try:
            if len(body) > max_bytes + 1024:
                raise ValueError("metadata_too_large")
            if item.get("raw_block"):
                if not verify_block(parsed, body):
                    raise ValueError("hash_mismatch")
                if codec == CODEC_RAW:
                    content = body
                else:
                    content = single_block_unixfs_content(body)
                    if content is None:
                        raise ValueError("unsupported_multiblock_or_layout")
            elif codec == CODEC_RAW:
                if not verify_block(parsed, body):
                    raise ValueError("hash_mismatch")
                content = body
            else:
                if not verify_block(parsed, small_unixfs_node(body)):
                    raise ValueError("unsupported_multiblock_or_layout")
                content = body
            if len(content) > max_bytes:
                raise ValueError("metadata_too_large")
            metadata = json.loads(content.decode("utf-8", "strict"))
            image = metadata.get("image", "") if isinstance(metadata, dict) else ""
            if not isinstance(image, str) or not image.strip():
                raise ValueError("metadata_no_image")
            return content, image.strip(), ""
        except Exception as exc:  # noqa: BLE001
            return None, "", str(exc)[:120] if isinstance(exc, ValueError) else type(exc).__name__

    for host, raw_block in endpoints:
        threading.Thread(target=one, args=(host, raw_block), daemon=True).start()
    selected = None
    failures = []
    deadline = time.monotonic() + timeout + 1
    while len(failures) < len(endpoints) and time.monotonic() < deadline:
        try:
            item = results.get(timeout=0.05)
        except queue.Empty:
            continue
        content, image, validation_error = validate(item)
        done_ms, done_ns = now_row_time()
        item["metadata_content"] = content
        item["metadata_image"] = image
        item["validation_error"] = validation_error
        item["validation_done_ms"] = done_ms
        item["validation_done_ns"] = done_ns
        if content is not None and image:
            selected = item
            break
        failures.append(item)
    if selected is None:
        selected = failures[0] if failures else {
            "host": "race", "status": 0, "transport_error": "race_timeout", "body": b"",
            "elapsed_ms": (time.monotonic_ns() - start_ns) / 1e6,
            "validation_error": "race_timeout",
            "validation_done_ms": 0, "validation_done_ns": time.monotonic_ns(),
        }
    body = selected["body"]
    download_ns = start_ns + int(selected["elapsed_ms"] * 1e6)
    done_ns = selected["validation_done_ns"]
    row = {
        "status": selected["status"], "transport_error": selected["transport_error"], "bytes": len(body),
        "download_ms": selected["elapsed_ms"], "transport": selected["host"],
    }
    content = selected.get("metadata_content")
    image = selected.get("metadata_image") or ""
    if content is None or not image:
        row["error"] = selected.get("validation_error") or selected["transport_error"] or "http_status"
        return row
    row.update({
        "validated": True, "image": image, "metadata_bytes": len(content),
        "validate_ms": (done_ns - download_ns) / 1e6,
        "total_ms": (done_ns - start_ns) / 1e6,
        "validated_mono_ns": done_ns, "validated_time_ms": selected["validation_done_ms"],
    })
    return row


class ImageLeadFetcher:
    """Trigger independent accelerated/PumpDev/public metadata-to-image-CID measurements."""

    def __init__(self, recorder, max_bytes=16384):
        self.recorder = recorder
        self.max_bytes = max_bytes
        self.metadata = {}
        self.tasks = []

    def observe(self, source, mint, signature, uri, mono_ns):
        cid, path = split_ipfs_ref(uri)
        if not cid or path:
            return
        identity = cid_identity_key(cid)
        if not identity:
            return
        row = self.metadata.get(identity)
        if row is None:
            row = {"cid": cid, "identity": identity, "first_source": source,
                   "first_mono_ns": mono_ns, "mint": mint, "signature": signature,
                   "arms": set()}
            self.metadata[identity] = row
            self.start(row, "accelerated", source, mono_ns, mint, signature)
        if source == "pumpdev":
            self.start(row, "pumpdev", source, mono_ns, mint, signature)
        elif source == "solana-logs-public":
            self.start(row, "public-ws", source, mono_ns, mint, signature)

    def start(self, row, arm, source, trigger_mono_ns, mint, signature):
        if arm in row["arms"]:
            return
        row["arms"].add(arm)
        self.tasks.append(asyncio.create_task(self.measure(
            row["cid"], row["identity"], arm, source, trigger_mono_ns, mint, signature)))

    async def measure(self, cid, identity, arm, source, trigger_mono_ns, mint, signature):
        result = await asyncio.to_thread(fetch_verified_metadata, cid, 8, self.max_bytes)
        time_ms, mono_ns = now_row_time()
        row = {
            "type": "image_cid", "chain": "solana", "arm": arm, "trigger_source": source,
            "cid": cid, "metadata_identity": identity, "mint": mint, "signature": signature,
            "trigger_mono_ns": trigger_mono_ns, "measure_mono_ns": mono_ns, "time_ms": time_ms,
            "mono_ns": mono_ns,
        }
        row.update(result)
        if result.get("validated_mono_ns"):
            row["trigger_to_image_ms"] = (result["validated_mono_ns"] - trigger_mono_ns) / 1e6
        self.recorder.emit(row)

    async def drain(self, grace=8):
        if not self.tasks:
            return
        done, pending = await asyncio.wait(self.tasks, timeout=grace)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self.recorder.event("image-fetch", "drain", total=len(self.tasks),
                            done=len(done), cancelled=len(pending))


def endpoint_with_key(endpoint, api_key):
    parts = urllib.parse.urlsplit(endpoint)
    query = parts.query + ("&" if parts.query else "") + urllib.parse.urlencode({"api-key": api_key})
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))


async def read_ack(ws, expected_id=1, timeout=10):
    while True:
        raw = await asyncio.wait_for(ws.recv(), timeout)
        if isinstance(raw, bytes):
            continue
        msg = json.loads(raw)
        if msg.get("id") == expected_id:
            if "result" not in msg:
                raise ValueError("subscription rejected: " + json.dumps(msg.get("error"), sort_keys=True)[:200])
            return msg["result"]


async def pumpdev_source(recorder, url, stop):
    source = "pumpdev"
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2 * 1024 * 1024) as ws:
        await ws.send(json.dumps({"method": "subscribeNewToken"}))
        recorder.event(source, "subscribed", endpoint=endpoint_authority(url))
        async for raw in ws:
            if stop.is_set():
                return True
            try:
                event = json.loads(raw)
            except (ValueError, TypeError):
                recorder.event(source, "bad_json")
                continue
            if event.get("type") and not event.get("txType"):
                continue
            if event.get("txType") not in (None, "create"):
                continue
            mint = event.get("mint") or event.get("token") or ""
            uri = (event.get("uri") or event.get("metadataUri") or event.get("metadata_uri") or "").strip()
            if not mint or not uri:
                continue
            recorder.observation(
                source, mint=mint, signature=str(event.get("signature") or ""), uri=uri,
                symbol=event.get("symbol") or "", stage="launchpad", trust="confirmed",
                extraction="launchpad_json",
            )
    return False


class StreamMeter:
    def __init__(self):
        self.messages = 0
        self.bytes = 0

    def add(self, size):
        before = self.bytes // (1024 * 1024)
        self.messages += 1
        self.bytes += size
        return self.bytes // (1024 * 1024) != before or self.messages % 10 == 0


async def logs_source(recorder, source, url, stop, max_stream_bytes=0):
    meter = StreamMeter()
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2 * 1024 * 1024) as ws:
        await ws.send(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
            "params": [{"mentions": [PUMP_MINT_AUTHORITY]}, {"commitment": "processed"}],
        }))
        subscription = await read_ack(ws)
        recorder.event(source, "subscribed", endpoint=endpoint_authority(url), subscription=subscription)
        async for raw in ws:
            if stop.is_set():
                return True
            size = len(raw) if isinstance(raw, bytes) else len(raw.encode("utf-8"))
            if meter.add(size):
                recorder.event(source, "stream_progress", stream_bytes=meter.bytes,
                               stream_messages=meter.messages,
                               estimated_stream_credits=round(meter.bytes * 20 / (1024 * 1024), 3))
            if isinstance(raw, bytes):
                continue
            if max_stream_bytes and meter.bytes >= max_stream_bytes:
                recorder.event(source, "budget_stop", stream_bytes=meter.bytes,
                               stream_messages=meter.messages,
                               estimated_stream_credits=round(meter.bytes * 20 / (1024 * 1024), 3))
                return True
            try:
                msg = json.loads(raw)
            except ValueError:
                recorder.event(source, "bad_json")
                continue
            params = msg.get("params") or {}
            if params.get("subscription") != subscription:
                continue
            value = ((params.get("result") or {}).get("value") or {})
            if value.get("err") is not None:
                continue
            signature = str(value.get("signature") or "")
            for mint, uri in pump_create_events_from_logs(value.get("logs")):
                recorder.observation(
                    source, mint=mint, signature=signature, uri=uri, stage="processed",
                    trust="confirmed", extraction="log_messages",
                )
    return False


async def transaction_source(recorder, url, stop, max_stream_bytes=0):
    source = "helius-tx-processed"
    meter = StreamMeter()
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=8 * 1024 * 1024) as ws:
        await ws.send(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "transactionSubscribe",
            "params": [
                {"accountRequired": [PUMP_PROGRAM, PUMP_MINT_AUTHORITY], "failed": False, "vote": False},
                {"commitment": "processed", "encoding": "base64", "transactionDetails": "full",
                 "maxSupportedTransactionVersion": 1},
            ],
        }))
        subscription = await read_ack(ws)
        recorder.event(source, "subscribed", endpoint=endpoint_authority(url), subscription=subscription)
        async for raw in ws:
            if stop.is_set():
                return True
            size = len(raw) if isinstance(raw, bytes) else len(raw.encode("utf-8"))
            if meter.add(size):
                recorder.event(source, "stream_progress", stream_bytes=meter.bytes,
                               stream_messages=meter.messages,
                               estimated_stream_credits=round(meter.bytes * 20 / (1024 * 1024), 3))
            if isinstance(raw, bytes):
                continue
            if max_stream_bytes and meter.bytes >= max_stream_bytes:
                recorder.event(source, "budget_stop", stream_bytes=meter.bytes,
                               stream_messages=meter.messages,
                               estimated_stream_credits=round(meter.bytes * 20 / (1024 * 1024), 3))
                return True
            try:
                msg = json.loads(raw)
            except ValueError:
                recorder.event(source, "bad_json")
                continue
            params = msg.get("params") or {}
            if params.get("subscription") != subscription:
                continue
            result = params.get("result") or {}
            wrapper = result.get("transaction") or {}
            meta = wrapper.get("meta") or {}
            if meta.get("err") is not None:
                continue
            signature = str(result.get("signature") or "")
            for mint, uri in pump_create_events_from_logs(meta.get("logMessages")):
                recorder.observation(
                    source, mint=mint, signature=signature, uri=uri, stage="processed",
                    trust="confirmed", extraction="transaction_log_messages", slot=result.get("slot") or 0,
                )
    return False


async def grpc_source(recorder, source, endpoint, token, stop):
    """Filtered Yellowstone/LaserStream processed create source used as a same-window control."""
    try:
        import grpc
        import geyser_pb2
        import geyser_pb2_grpc
        from fetchd_solana_grpc import extract_creates, grpc_endpoint_target, subscribe_request
    except ImportError as exc:
        raise RuntimeError("grpc source requires grpcio and generated protobuf modules") from exc
    metadata = grpc.metadata_call_credentials(
        lambda _ctx, callback: callback((("x-token", token),), None)
    )
    creds = grpc.composite_channel_credentials(grpc.ssl_channel_credentials(), metadata)
    options = [
        ("grpc.keepalive_time_ms", 30000),
        ("grpc.keepalive_timeout_ms", 10000),
        ("grpc.keepalive_permit_without_calls", True),
        ("grpc.http2.min_time_between_pings_ms", 10000),
        ("grpc.max_receive_message_length", 16 * 1024 * 1024),
    ]
    target = grpc_endpoint_target(endpoint)
    async with grpc.aio.secure_channel(target, creds, options=options) as channel:
        stub = geyser_pb2_grpc.GeyserStub(channel)
        request = subscribe_request(geyser_pb2)
        recorder.event(source, "subscribed", endpoint=endpoint.split("://", 1)[-1])
        async for update in stub.Subscribe(iter([request])):
            if stop.is_set():
                return True
            for row in extract_creates(update):
                mint = row.get("mint") or ""
                uri = (row.get("uri") or "").strip()
                if not mint or not uri:
                    continue
                recorder.observation(
                    source, mint=mint, signature=str(row.get("signature") or ""), uri=uri,
                    symbol=row.get("symbol") or "", stage="processed", trust="confirmed",
                    extraction="grpc_create_instruction", slot=row.get("slot") or 0,
                    tx_index=row.get("tx_index") or 0, instruction=row.get("instruction_variant") or "",
                )
    return False


class PreconfBudget:
    def __init__(self, max_messages=0, max_credits=0):
        self.max_messages = max_messages
        self.max_credits = max_credits
        self.messages = 0
        self.slots = {}
        self.estimated_credits = 0.0

    def charge(self, slot):
        self.messages += 1
        if slot:
            count = self.slots.get(slot, 0) + 1
            self.slots[slot] = count
            old = max(300, 10 * (count - 1)) if count > 1 else 0
            new = max(300, 10 * count)
            self.estimated_credits += new - old
        if self.max_messages and self.messages >= self.max_messages:
            return True
        if self.max_credits and self.estimated_credits >= self.max_credits:
            return True
        return False


class LinearBudget:
    def __init__(self, max_messages=0, max_credits=0, cost_per_message=0.1):
        self.max_messages = max_messages
        self.max_credits = max_credits
        self.cost_per_message = cost_per_message
        self.messages = 0
        self.estimated_credits = 0.0

    def charge(self):
        self.messages += 1
        self.estimated_credits += self.cost_per_message
        return ((self.max_messages and self.messages >= self.max_messages)
                or (self.max_credits and self.estimated_credits >= self.max_credits))


async def preprocessed_source(recorder, url, stop, max_messages=0, max_credits=0):
    source = "helius-preprocessed"
    budget = LinearBudget(max_messages, max_credits, 0.1)
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2 * 1024 * 1024) as ws:
        await ws.send(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "preprocessedSubscribe",
            "params": {"accountInclude": [], "accountExclude": [], "accountRequired": [PUMP_PROGRAM, PUMP_MINT_AUTHORITY]},
        }))
        subscription = await read_ack(ws)
        recorder.event(source, "subscribed", endpoint=endpoint_authority(url), subscription=subscription)
        async for raw in ws:
            if stop.is_set():
                return True
            if not isinstance(raw, bytes):
                continue
            frame = bytes(raw)
            if len(frame) < 73 or frame[0] != 1:
                recorder.frame(source, parse_status="bad_frame")
                continue
            slot = int.from_bytes(frame[1:9], "little")
            signature = b58encode(frame[9:73])
            tx_bytes = frame[73:]
            parse_status = "ok"
            try:
                creates = extract_pump_creates_from_wire_tx(tx_bytes)
            except UnsupportedTxVersion as exc:
                creates = []
                parse_status = "unsupported_" + str(exc)
            except TxParseError as exc:
                creates = []
                parse_status = "parse_" + str(exc)
            over = budget.charge()
            recorder.frame(source, signature=signature, slot=slot, tx_bytes=len(tx_bytes),
                           parse_status=parse_status, estimated_credits=round(budget.estimated_credits, 4),
                           budget_messages=budget.messages)
            for ev in creates:
                recorder.observation(
                    source, mint=ev["mint"], signature=signature or ev["signature"], uri=ev["uri"],
                    symbol=ev["symbol"], stage="preprocessed", trust="speculative",
                    extraction="wire_create_instruction", slot=slot, tx_version=ev["tx_version"],
                    instruction=ev["instruction"],
                )
            if over:
                recorder.event(source, "budget_stop", messages=budget.messages,
                               estimated_credits=round(budget.estimated_credits, 4))
                return True
    return False


async def preconf_source(recorder, url, stop, max_messages=0, max_credits=0):
    source = "helius-preconf"
    budget = PreconfBudget(max_messages, max_credits)
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2 * 1024 * 1024) as ws:
        await ws.send(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "preconfSubscribe",
            "params": [{"instructions": create_instruction_filters()}],
        }))
        subscription = await read_ack(ws)
        recorder.event(source, "subscribed", endpoint=endpoint_authority(url), subscription=subscription)
        async for raw in ws:
            if stop.is_set():
                return True
            if not isinstance(raw, bytes):
                continue
            frame = bytes(raw)
            if not frame:
                continue
            if frame[0] == 128:
                slot = int.from_bytes(frame[1:9], "little") if len(frame) >= 10 else 0
                recorder.event(source, "slot_status", slot=slot,
                               slot_status=frame[9] if len(frame) >= 10 else -1)
                continue
            if frame[0] != 1 or len(frame) <= 18:
                recorder.frame(source, parse_status="bad_frame")
                continue
            slot = int.from_bytes(frame[1:9], "little")
            tx_index = int.from_bytes(frame[9:17], "little")
            status_code = frame[17]
            status = {0: "failed", 1: "success", 2: "unknown"}.get(status_code, "status_" + str(status_code))
            tx_bytes = frame[18:]
            parse_status = "ok"
            signature = ""
            try:
                creates = extract_pump_creates_from_wire_tx(tx_bytes)
                if creates:
                    signature = creates[0]["signature"]
            except UnsupportedTxVersion as exc:
                creates = []
                parse_status = "unsupported_" + str(exc)
            except TxParseError as exc:
                creates = []
                parse_status = "parse_" + str(exc)
            over = budget.charge(slot)
            recorder.frame(source, signature=signature, slot=slot, status=status, tx_index=tx_index,
                           tx_bytes=len(tx_bytes), parse_status=parse_status,
                           estimated_credits=round(budget.estimated_credits, 4),
                           budget_messages=budget.messages)
            for ev in creates:
                trust = "speculative" if status == "success" else "hint"
                recorder.observation(
                    source, mint=ev["mint"], signature=signature or ev["signature"], uri=ev["uri"],
                    symbol=ev["symbol"], stage="preconf", trust=trust,
                    extraction="wire_create_instruction", slot=slot, status=status,
                    tx_index=tx_index, tx_version=ev["tx_version"], instruction=ev["instruction"],
                )
            if over:
                recorder.event(source, "budget_stop", messages=budget.messages,
                               estimated_credits=round(budget.estimated_credits, 4))
                return True
    return False


def redacted_exception_text(exc, secrets=()):
    """Format source errors without copying endpoint credentials into JSONL."""
    text = str(exc)
    for secret in secrets:
        if not secret:
            continue
        variants = {secret, urllib.parse.quote(secret, safe=""), urllib.parse.quote_plus(secret, safe="")}
        for value in variants:
            if value:
                text = text.replace(value, "<redacted>")
    return type(exc).__name__ + ":" + text[:160]


async def supervise(name, factory, recorder, stop, secrets=()):
    while not stop.is_set():
        try:
            done = await factory()
            if done:
                return
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            recorder.event(name, "error", error=redacted_exception_text(exc, secrets))
        try:
            await asyncio.wait_for(stop.wait(), 3)
        except asyncio.TimeoutError:
            pass


async def run(args):
    recorder = Recorder(args.out)
    fetcher = ImageLeadFetcher(recorder)
    stop = asyncio.Event()

    def observation(source, mint="", signature="", uri="", symbol="", stage="", trust="", **extra):
        time_ms, mono_ns = now_row_time()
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
    recorder.event("run", "start", duration=args.duration)
    tasks = []
    api_key = os.environ.get(args.helius_api_key_env, "").strip()

    if args.pumpdev_wss:
        tasks.append(asyncio.create_task(supervise(
            "pumpdev", lambda: pumpdev_source(recorder, args.pumpdev_wss, stop), recorder, stop)))
    if args.public_solana_wss:
        tasks.append(asyncio.create_task(supervise(
            "solana-logs-public", lambda: logs_source(recorder, "solana-logs-public", args.public_solana_wss, stop), recorder, stop)))
    if api_key:
        mainnet = endpoint_with_key(args.helius_mainnet_wss, api_key)
        beta = endpoint_with_key(args.helius_beta_wss, api_key)
        if args.helius_logs:
            tasks.append(asyncio.create_task(supervise(
                "helius-logs", lambda: logs_source(recorder, "helius-logs", mainnet, stop,
                                                        args.helius_logs_max_mb * 1024 * 1024), recorder, stop, secrets=(api_key,))))
        if args.helius_transaction:
            tasks.append(asyncio.create_task(supervise(
                "helius-tx-processed", lambda: transaction_source(recorder, mainnet, stop,
                                                              args.helius_tx_max_mb * 1024 * 1024), recorder, stop, secrets=(api_key,))))
        if args.enable_preprocessed:
            tasks.append(asyncio.create_task(supervise(
                "helius-preprocessed",
                lambda: preprocessed_source(recorder, beta, stop, args.preprocessed_max_messages,
                                            args.preprocessed_max_credits), recorder, stop, secrets=(api_key,))))
        if args.enable_preconf:
            tasks.append(asyncio.create_task(supervise(
                "helius-preconf",
                lambda: preconf_source(recorder, beta, stop, args.preconf_max_messages,
                                       args.preconf_max_credits), recorder, stop, secrets=(api_key,))))
    if not api_key:
        recorder.event("run", "helius_disabled", reason="missing_env:" + args.helius_api_key_env)
    grpc_token = os.environ.get(args.grpc_token_env, "").strip()
    grpc_endpoints = [x.strip() for x in (args.grpc_endpoints or "").split(",") if x.strip()]
    if grpc_endpoints and grpc_token:
        for i, endpoint in enumerate(grpc_endpoints):
            source = "helius-grpc" if i == 0 else "helius-grpc-" + str(i + 1)
            tasks.append(asyncio.create_task(supervise(
                source, lambda endpoint=endpoint, source=source: grpc_source(
                    recorder, source, endpoint, grpc_token, stop), recorder, stop, secrets=(grpc_token,))))
    elif grpc_endpoints:
        recorder.event("run", "grpc_disabled", reason="missing_env:" + args.grpc_token_env)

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
        await fetcher.drain(args.fetch_grace)
        recorder.event("run", "end", duration_actual_ms=int((time.monotonic() - started) * 1000))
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
    parser.add_argument("--fetch-grace", type=positive_or_zero, default=8,
                        help="seconds to wait for in-flight metadata/image-CID probes after sources stop")
    parser.add_argument("--pumpdev-wss", default="wss://pumpdev.io/ws")
    parser.add_argument("--public-solana-wss", default="wss://api.mainnet-beta.solana.com")
    parser.add_argument("--helius-api-key-env", default="HELIUS_API_KEY")
    parser.add_argument("--helius-mainnet-wss", default="wss://mainnet.helius-rpc.com/")
    parser.add_argument("--helius-beta-wss", default="wss://beta.helius-rpc.com/")
    parser.add_argument("--helius-logs", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--helius-transaction", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--helius-logs-max-mb", type=positive_or_zero, default=25,
                        help="client-side LaserStream logs byte cap; 20 credits/MiB estimate, 0 disables cap")
    parser.add_argument("--helius-tx-max-mb", type=positive_or_zero, default=25,
                        help="client-side transactionSubscribe byte cap; 20 credits/MiB estimate, 0 disables cap")
    parser.add_argument("--enable-preprocessed", action="store_true")
    parser.add_argument("--enable-preconf", action="store_true")
    parser.add_argument("--preprocessed-max-messages", type=int, default=0)
    parser.add_argument("--preprocessed-max-credits", type=positive_or_zero, default=0)
    parser.add_argument("--preconf-max-messages", type=int, default=0)
    parser.add_argument("--preconf-max-credits", type=positive_or_zero, default=0)
    parser.add_argument("--grpc-endpoints", default="",
                        help="comma-separated Yellowstone/LaserStream endpoints; empty disables gRPC control")
    parser.add_argument("--grpc-token-env", default="GEYSER_X_TOKEN_HELIUS_TYO")
    args = parser.parse_args()
    if args.enable_preprocessed and not (args.preprocessed_max_messages or args.preprocessed_max_credits):
        parser.error("preprocessed requires a message or credit cap")
    if args.enable_preconf and not (args.preconf_max_messages or args.preconf_max_credits):
        parser.error("preconf requires a message or credit cap")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
