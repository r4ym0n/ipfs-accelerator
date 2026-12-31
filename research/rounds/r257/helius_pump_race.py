#!/usr/bin/env python3
"""Pairwise first-seen race: Helius Yellowstone gRPC vs PumpDev websocket.

The measurement clock is this process's local receive time for both sources. Chain
or provider timestamps are recorded only as diagnostics.
"""
import argparse
import asyncio
import json
import os
import resource
import socket
import statistics
import struct
import sys
import time
import urllib.parse
from pathlib import Path

PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMP_MINT_AUTHORITY = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"
PUMP_CREATE_PREFIX = struct.pack("<Q", 8576854823835016728)
CREATE_VARIANTS = {
    PUMP_CREATE_PREFIX: ("create", 7),
    bytes.fromhex("d6904cec5f8b31b4"): ("create_v2", 5),
}
DEFAULT_ENDPOINT = "https://laserstream-mainnet-tyo.helius-rpc.com:443"
DEFAULT_PUMPDEV = "wss://pumpdev.io/ws"
B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58encode(data):
    data = bytes(data)
    zeros = len(data) - len(data.lstrip(b"\0"))
    n = int.from_bytes(data, "big")
    chars = []
    while n:
        n, rem = divmod(n, 58)
        chars.append(B58_ALPHABET[rem])
    return "1" * zeros + "".join(reversed(chars))


def now():
    return time.time(), time.monotonic()


class NdjsonWriter:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fp = self.path.open("a", buffering=1)
        self.lock = asyncio.Lock()

    async def emit(self, row):
        ts, mono = now()
        row = dict(row)
        row.setdefault("ts", ts)
        row.setdefault("mono", mono)
        async with self.lock:
            self.fp.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")

    def close(self):
        self.fp.close()


def tcp_connect_ms(url, attempts=3):
    u = urllib.parse.urlsplit(url)
    host = u.hostname
    if not host:
        return []
    port = u.port or (443 if u.scheme in ("https", "wss") else 80)
    out = []
    for _ in range(attempts):
        sock = socket.socket()
        sock.settimeout(3)
        start = time.monotonic()
        try:
            sock.connect((host, port))
            out.append((time.monotonic() - start) * 1000)
        except OSError:
            pass
        finally:
            sock.close()
    return out


def endpoint_target(endpoint):
    u = urllib.parse.urlsplit(endpoint)
    if u.scheme in ("http", "https"):
        if not u.hostname:
            raise ValueError("bad gRPC endpoint")
        return u.hostname + ":" + str(u.port or (443 if u.scheme == "https" else 80))
    return endpoint


def ensure_generated(proto_dir, out_dir):
    """Generate Python protobuf bindings into the run directory."""
    out = Path(out_dir)
    marker = out / ".complete"
    if marker.exists():
        return out
    out.mkdir(parents=True, exist_ok=True)
    import grpc_tools
    from grpc_tools import protoc
    proto_dir = str(Path(proto_dir))
    protobuf_include = str(Path(grpc_tools.__file__).parent / "_proto")
    rc = protoc.main([
        "grpc_tools.protoc",
        "-I", proto_dir,
        "-I", protobuf_include,
        "--python_out", str(out),
        "--grpc_python_out", str(out),
        str(Path(proto_dir) / "geyser.proto"),
        str(Path(proto_dir) / "solana-storage.proto"),
    ])
    if rc != 0:
        raise RuntimeError("protoc failed")
    marker.write_text("ok\n")
    return out


def read_string(data, offset):
    length = struct.unpack_from("<I", data, offset)[0]
    offset += 4
    value = data[offset:offset + length].decode("utf-8", "replace")
    return value, offset + length


def decode_create_instruction(data, keys, account_indexes, user_index=7):
    offset = 8
    name, offset = read_string(data, offset)
    symbol, offset = read_string(data, offset)
    uri, offset = read_string(data, offset)
    creator = b58encode(data[offset:offset + 32]) if len(data) >= offset + 32 else ""

    def account(position):
        if position >= len(account_indexes):
            return ""
        index = account_indexes[position]
        if index >= len(keys):
            return ""
        return b58encode(keys[index])

    return {
        "name": name,
        "symbol": symbol,
        "uri": uri,
        "creator": creator,
        "mint": account(0),
        "bonding_curve": account(2),
        "associated_bonding_curve": account(3),
        "user": account(user_index),
    }


def instruction_candidates(msg, meta):
    for ix in msg.instructions:
        yield "top", ix
    for inner in meta.inner_instructions:
        for ix in inner.instructions:
            yield "inner", ix


def extract_creates(update):
    """Extract pump.fun create instructions from a Yellowstone transaction update."""
    if not update.HasField("transaction"):
        return []
    wrapper = update.transaction
    info = wrapper.transaction
    tx = info.transaction
    msg = tx.message
    meta = info.meta
    keys = list(msg.account_keys) + list(meta.loaded_writable_addresses) + list(meta.loaded_readonly_addresses)
    signature = b58encode(info.signature)
    out = []
    for path, ix in instruction_candidates(msg, meta):
        data = bytes(ix.data)
        variant = next((v for prefix, v in CREATE_VARIANTS.items() if data.startswith(prefix)), None)
        if variant is None:
            continue
        if ix.program_id_index >= len(keys) or b58encode(keys[ix.program_id_index]) != PUMP_PROGRAM_ID:
            continue
        variant_name, user_index = variant
        row = {
            "signature": signature,
            "slot": wrapper.slot,
            "tx_index": info.index,
            "instruction_path": path,
            "instruction_variant": variant_name,
        }
        try:
            row.update(decode_create_instruction(data, keys, bytes(ix.accounts), user_index=user_index))
        except Exception as exc:  # keep signature-only evidence for pairing
            row["decode_error"] = type(exc).__name__
        out.append(row)
    return out


async def watch_pumpdev(writer, url, stop, connected):
    import websockets
    while not stop.is_set():
        try:
            async with websockets.connect(url, open_timeout=8, ping_interval=20,
                                          ping_timeout=20, max_size=2 * 1024 * 1024) as ws:
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                connected.set()
                await writer.emit({"type": "source_state", "source": "pumpdev", "state": "connected"})
                async for raw in ws:
                    recv_ts, recv_mono = now()
                    try:
                        event = json.loads(raw)
                    except json.JSONDecodeError:
                        await writer.emit({"type": "bad_json", "source": "pumpdev"})
                        continue
                    if event.get("type") and not event.get("txType"):
                        continue
                    if event.get("txType") not in (None, "create"):
                        continue
                    mint = event.get("mint") or event.get("token") or ""
                    if not mint:
                        continue
                    await writer.emit({
                        "type": "create", "source": "pumpdev", "ts": recv_ts, "mono": recv_mono,
                        "mint": mint, "signature": str(event.get("signature") or ""),
                        "uri": (event.get("uri") or event.get("metadataUri") or "").strip(),
                        "symbol": event.get("symbol") or "",
                        "name": event.get("name") or "",
                    })
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await writer.emit({"type": "source_state", "source": "pumpdev", "state": "disconnected",
                               "error": type(exc).__name__ + ":" + str(exc)[:160]})
            try:
                await asyncio.wait_for(stop.wait(), 1.0)
            except asyncio.TimeoutError:
                pass


async def grpc_stream(writer, args, stop, connected):
    gen_dir = ensure_generated(Path(__file__).parent / "proto", Path(args.out).parent / "generated-proto")
    sys.path.insert(0, str(gen_dir))
    import grpc
    import geyser_pb2
    import geyser_pb2_grpc

    token = os.environ.get(args.token_env, "")
    if not token:
        raise RuntimeError(args.token_env + " is required")
    target = endpoint_target(args.endpoint)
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
    async with grpc.aio.secure_channel(target, creds, options=options) as channel:
        stub = geyser_pb2_grpc.GeyserStub(channel)
        request = geyser_pb2.SubscribeRequest(
            transactions={
                "pump_create_candidates": geyser_pb2.SubscribeRequestFilterTransactions(
                    vote=False,
                    failed=False,
                    account_include=[PUMP_PROGRAM_ID],
                    account_required=[PUMP_PROGRAM_ID, PUMP_MINT_AUTHORITY],
                )
            },
            commitment=geyser_pb2.CommitmentLevel.PROCESSED,
        )
        connected.set()
        await writer.emit({"type": "source_state", "source": "helius_grpc", "state": "connected",
                           "endpoint": urllib.parse.urlsplit(args.endpoint).hostname or target})
        tx_updates = 0
        creates_seen = 0
        last_heartbeat = time.monotonic()
        async for update in stub.Subscribe(iter([request])):
            recv_ts, recv_mono = now()
            if update.HasField("transaction"):
                tx_updates += 1
            creates = extract_creates(update)
            creates_seen += len(creates)
            if recv_mono - last_heartbeat >= 5:
                last_heartbeat = recv_mono
                await writer.emit({"type": "stream_progress", "source": "helius_grpc",
                                   "tx_updates": tx_updates, "create_matches": creates_seen})
            for row in creates:
                created_ms = 0
                if update.HasField("created_at"):
                    created_ms = update.created_at.seconds * 1000 + update.created_at.nanos // 1000000
                await writer.emit({
                    "type": "create", "source": "helius_grpc", "ts": recv_ts, "mono": recv_mono,
                    "grpc_created_at_ms": created_ms,
                    "filters": list(update.filters),
                    **row,
                })


async def watch_grpc(writer, args, stop, connected):
    while not stop.is_set():
        try:
            await grpc_stream(writer, args, stop, connected)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await writer.emit({"type": "source_state", "source": "helius_grpc", "state": "disconnected",
                               "error": type(exc).__name__ + ":" + str(exc)[:160]})
            try:
                await asyncio.wait_for(stop.wait(), 1.0)
            except asyncio.TimeoutError:
                pass


def percentile(values, pct):
    if not values:
        return None
    values = sorted(values)
    pos = (len(values) - 1) * pct / 100.0
    low = int(pos)
    high = min(low + 1, len(values) - 1)
    frac = pos - low
    return values[low] * (1 - frac) + values[high] * frac


def first_by(rows, key):
    out = {}
    for row in rows:
        value = row.get(key) or ""
        if value and value not in out:
            out[value] = row
    return out


def analyze(path, warmup=2.0):
    rows = []
    with open(path) as fp:
        for line in fp:
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    connected = {}
    for row in rows:
        if row.get("type") == "source_state" and row.get("state") == "connected":
            connected.setdefault(row.get("source"), row.get("mono", 0))
    start = max(connected.values()) + warmup if len(connected) == 2 else 0
    creates = [r for r in rows if r.get("type") == "create" and r.get("mono", 0) >= start]
    pump = first_by([r for r in creates if r.get("source") == "pumpdev"], "signature")
    grpc = first_by([r for r in creates if r.get("source") == "helius_grpc"], "signature")
    paired_sig = sorted(set(pump) & set(grpc))
    deltas = [(grpc[s]["mono"] - pump[s]["mono"]) * 1000 for s in paired_sig]
    created_pairs = [s for s in paired_sig if grpc[s].get("grpc_created_at_ms")]
    local_after_created = [(grpc[s]["ts"] * 1000 - grpc[s]["grpc_created_at_ms"]) for s in created_pairs]
    created_minus_pump = [(grpc[s]["grpc_created_at_ms"] - pump[s]["ts"] * 1000) for s in created_pairs]
    mint_match = sum(1 for s in paired_sig if pump[s].get("mint") and pump[s].get("mint") == grpc[s].get("mint"))
    uri_match = sum(1 for s in paired_sig if pump[s].get("uri") and pump[s].get("uri") == grpc[s].get("uri"))
    grpc_rows = list(grpc.values())
    progress = [r for r in rows if r.get("type") == "stream_progress" and r.get("source") == "helius_grpc"]
    stats_rows = [r for r in rows if r.get("type") == "process_stats"]
    process_stats = stats_rows[-1] if stats_rows else {}
    disconnects = [r for r in rows if r.get("type") == "source_state" and r.get("state") == "disconnected"]
    probes = {r.get("target"): r.get("tcp_connect_ms", []) for r in rows if r.get("type") == "network_probe"}
    summary = {
        "input": str(path),
        "measurement_start_mono": start,
        "warmup_seconds": warmup,
        "pumpdev_unique_signatures": len(pump),
        "grpc_unique_create_signatures": len(grpc),
        "paired_signatures": len(paired_sig),
        "pumpdev_coverage_by_grpc": len(paired_sig) / len(pump) if pump else None,
        "grpc_create_coverage_by_pumpdev": len(paired_sig) / len(grpc) if grpc else None,
        "paired_delta_ms_grpc_minus_pumpdev": {
            "count": len(deltas),
            "mean": statistics.fmean(deltas) if deltas else None,
            "p10": percentile(deltas, 10),
            "p50": percentile(deltas, 50),
            "p90": percentile(deltas, 90),
            "min": min(deltas) if deltas else None,
            "max": max(deltas) if deltas else None,
            "grpc_first_count": sum(1 for x in deltas if x < -1),
            "pumpdev_first_count": sum(1 for x in deltas if x > 1),
            "within_1ms_count": sum(1 for x in deltas if abs(x) <= 1),
        },
        "grpc_server_created_at_diagnostics": {
            "note": "provider clock is not the race clock; cross-service clock skew is possible",
            "local_receive_minus_created_ms": {
                "mean": statistics.fmean(local_after_created) if local_after_created else None,
                "p50": percentile(local_after_created, 50),
                "p90": percentile(local_after_created, 90),
            },
            "created_at_minus_pumpdev_local_ms": {
                "mean": statistics.fmean(created_minus_pump) if created_minus_pump else None,
                "p50": percentile(created_minus_pump, 50),
                "p90": percentile(created_minus_pump, 90),
            },
        },
        "paired_mint_exact_match": mint_match,
        "paired_uri_exact_match": uri_match,
        "grpc_decode": {
            "with_mint": sum(1 for r in grpc_rows if r.get("mint")),
            "with_uri": sum(1 for r in grpc_rows if r.get("uri")),
            "decode_errors": sum(1 for r in grpc_rows if r.get("decode_error")),
            "inner_instruction_rows": sum(1 for r in grpc_rows if r.get("instruction_path") == "inner"),
            "variants": {
                variant: sum(1 for r in grpc_rows if r.get("instruction_variant") == variant)
                for variant in sorted({r.get("instruction_variant", "") for r in grpc_rows})
            },
        },
        "grpc_input": {
            "transaction_updates": max((r.get("tx_updates", 0) for r in progress), default=0),
            "create_matches": max((r.get("create_matches", 0) for r in progress), default=0),
        },
        "process": {
            "wall_seconds": process_stats.get("wall_seconds"),
            "cpu_seconds": process_stats.get("cpu_seconds"),
            "cpu_ratio": (process_stats.get("cpu_seconds") / process_stats.get("wall_seconds")
                         if process_stats.get("wall_seconds") else None),
        },
        "pumpdev_only_signatures": len(set(pump) - set(grpc)),
        "grpc_only_create_signatures": len(set(grpc) - set(pump)),
        "network_probe_tcp_connect_ms": {
            target: {"median": percentile(values, 50), "min": min(values) if values else None}
            for target, values in sorted(probes.items())
        },
        "disconnect_events": len(disconnects),
        "disconnects_by_source": {
            source: sum(1 for r in disconnects if r.get("source") == source)
            for source in sorted({r.get("source") for r in disconnects})
        },
    }
    return summary


async def run(args):
    start_usage = resource.getrusage(resource.RUSAGE_SELF)
    start_wall = time.monotonic()
    out = Path(args.out)
    if out.exists():
        out.unlink()
    writer = NdjsonWriter(out)
    stop = asyncio.Event()
    pump_connected = asyncio.Event()
    grpc_connected = asyncio.Event()
    await writer.emit({"type": "hello", "endpoint_region": endpoint_target(args.endpoint).split(":")[0],
                       "commitment": "processed", "pump_program": PUMP_PROGRAM_ID,
                       "note": "local receive time is the race clock"})
    await writer.emit({"type": "network_probe", "target": "helius_grpc",
                       "tcp_connect_ms": tcp_connect_ms(args.endpoint)})
    await writer.emit({"type": "network_probe", "target": "pumpdev",
                       "tcp_connect_ms": tcp_connect_ms(args.pumpdev_wss)})
    tasks = [
        asyncio.create_task(watch_pumpdev(writer, args.pumpdev_wss, stop, pump_connected)),
        asyncio.create_task(watch_grpc(writer, args, stop, grpc_connected)),
    ]
    try:
        await asyncio.sleep(args.seconds)
    finally:
        stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        end_usage = resource.getrusage(resource.RUSAGE_SELF)
        await writer.emit({
            "type": "process_stats",
            "wall_seconds": time.monotonic() - start_wall,
            "cpu_seconds": (end_usage.ru_utime + end_usage.ru_stime) - (start_usage.ru_utime + start_usage.ru_stime),
        })
        writer.close()
    summary = analyze(out, warmup=args.warmup)
    summary_path = Path(args.summary or str(out) + ".summary.json")
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps(summary, indent=2, ensure_ascii=False))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=300)
    ap.add_argument("--warmup", type=float, default=2.0)
    ap.add_argument("--endpoint", default=DEFAULT_ENDPOINT)
    ap.add_argument("--pumpdev-wss", default=DEFAULT_PUMPDEV)
    ap.add_argument("--token-env", default="GEYSER_X_TOKEN_HELIUS_TYO")
    ap.add_argument("--out", default="runs/r257/helius-pump-race.ndjson")
    ap.add_argument("--summary", default="")
    ap.add_argument("--analyze-only", action="store_true")
    args = ap.parse_args()
    if args.analyze_only:
        print(json.dumps(analyze(args.out, warmup=args.warmup), indent=2, ensure_ascii=False))
    else:
        asyncio.run(run(args))


if __name__ == "__main__":
    main()
