#!/usr/bin/env python3
"""R256 non-invasive Solana intake latency observer.

Records arrival time of pump.fun creation signals from launchpad, standard Solana
WebSocket, Helius LaserStream WebSocket, and optional paid pre-execution feeds.
It never downloads content, never writes to IPFS, and never logs API keys.
"""
import argparse
import asyncio
import base64
import json
import os
import sys
import time
import urllib.parse

import websockets

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")

from fetchd_core import PUMP_PROGRAM, endpoint_authority, pump_create_events_from_logs, b58encode  # noqa: E402

PUMP_MINT_AUTHORITY = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"
CREATE_DISCRIMINATOR = bytes([24, 30, 200, 40, 5, 28, 7, 119])
CREATE_V2_DISCRIMINATOR = bytes([214, 144, 76, 236, 95, 139, 49, 180])
B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


class TxParseError(ValueError):
    pass


class UnsupportedTxVersion(TxParseError):
    pass


def now_row_time():
    return time.time() * 1000, time.monotonic_ns()


def b58decode(text):
    value = 0
    for char in text:
        value = value * 58 + B58.index(char)
    raw = value.to_bytes((value.bit_length() + 7) // 8, "big") if value else b""
    return b"\0" * (len(text) - len(text.lstrip("1"))) + raw


def read_shortvec(buf, pos):
    value = shift = 0
    while True:
        if pos >= len(buf) or shift > 28:
            raise TxParseError("shortvec")
        byte = buf[pos]
        pos += 1
        value |= (byte & 0x7f) << shift
        if byte < 128:
            return value, pos
        shift += 7


def parse_create_instruction_data(data):
    """Decode pump create/create_v2 instruction args needed for intake."""
    if data[:8] not in (CREATE_DISCRIMINATOR, CREATE_V2_DISCRIMINATOR):
        return None
    pos = 8
    fields = []
    for _ in range(3):
        if pos + 4 > len(data):
            raise TxParseError("create_string_len")
        size = int.from_bytes(data[pos:pos + 4], "little")
        pos += 4
        if size > 4096 or pos + size > len(data):
            raise TxParseError("create_string")
        fields.append(data[pos:pos + size])
        pos += size
    if pos + 32 > len(data):
        raise TxParseError("create_creator")
    try:
        name, symbol, uri = [x.decode("utf-8") for x in fields]
    except UnicodeDecodeError as exc:
        raise TxParseError("create_utf8") from exc
    return {
        "name": name,
        "symbol": symbol,
        "uri": uri,
        "creator": b58encode(data[pos:pos + 32]),
        "instruction": "create_v2" if data[:8] == CREATE_V2_DISCRIMINATOR else "create",
    }


def parse_solana_wire_transaction(raw):
    """Parse legacy/v0 signatures-first and SIMD-0385 v1 wire transactions."""
    if raw and raw[0] == 0x81:
        return parse_solana_v1_wire_transaction(raw)
    pos = 0
    sig_count, pos = read_shortvec(raw, pos)
    if sig_count == 0 or sig_count > 32 or pos + sig_count * 64 > len(raw):
        raise TxParseError("signatures")
    first_sig = raw[pos:pos + 64]
    pos += sig_count * 64
    if pos >= len(raw):
        raise TxParseError("message")
    if raw[pos] & 0x80:
        version = raw[pos] & 0x7f
        pos += 1
        if version != 0:
            raise UnsupportedTxVersion("v" + str(version))
    else:
        version = "legacy"
    if pos + 3 > len(raw):
        raise TxParseError("header")
    pos += 3
    key_count, pos = read_shortvec(raw, pos)
    if key_count > 256 or pos + key_count * 32 > len(raw):
        raise TxParseError("account_keys")
    keys = [raw[pos + i * 32:pos + (i + 1) * 32] for i in range(key_count)]
    pos += key_count * 32
    if pos + 32 > len(raw):
        raise TxParseError("blockhash")
    pos += 32
    ix_count, pos = read_shortvec(raw, pos)
    instructions = []
    for _ in range(ix_count):
        if pos >= len(raw):
            raise TxParseError("instruction")
        program_idx = raw[pos]
        pos += 1
        account_count, pos = read_shortvec(raw, pos)
        if account_count > 256 or pos + account_count > len(raw):
            raise TxParseError("instruction_accounts")
        accounts = list(raw[pos:pos + account_count])
        pos += account_count
        data_len, pos = read_shortvec(raw, pos)
        if data_len > 4096 or pos + data_len > len(raw):
            raise TxParseError("instruction_data")
        data = raw[pos:pos + data_len]
        pos += data_len
        instructions.append({"program_idx": program_idx, "accounts": accounts, "data": data})
    return {
        "version": version,
        "signature": b58encode(first_sig),
        "keys": keys,
        "instructions": instructions,
    }


def parse_solana_v1_wire_transaction(raw):
    """Parse SIMD-0385 v1: message first, fixed signatures at the tail."""
    pos = 1
    if pos + 3 + 4 + 32 + 2 > len(raw):
        raise TxParseError("v1_header")
    num_signers = raw[pos]
    pos += 3
    config_mask = int.from_bytes(raw[pos:pos + 4], "little")
    pos += 4 + 32
    ix_count = raw[pos]
    key_count = raw[pos + 1]
    pos += 2
    if ix_count > 64 or key_count > 96 or pos + key_count * 32 > len(raw):
        raise TxParseError("account_keys")
    keys = [raw[pos + i * 32:pos + (i + 1) * 32] for i in range(key_count)]
    pos += key_count * 32
    config_len = bin(config_mask).count("1") * 4
    if pos + config_len + ix_count * 4 > len(raw):
        raise TxParseError("v1_config")
    pos += config_len
    headers = []
    for _ in range(ix_count):
        program_idx, account_count = raw[pos], raw[pos + 1]
        data_len = int.from_bytes(raw[pos + 2:pos + 4], "little")
        headers.append((program_idx, account_count, data_len))
        pos += 4
    instructions = []
    for program_idx, account_count, data_len in headers:
        if pos + account_count + data_len > len(raw):
            raise TxParseError("instruction_data")
        accounts = list(raw[pos:pos + account_count])
        pos += account_count
        data = raw[pos:pos + data_len]
        pos += data_len
        instructions.append({"program_idx": program_idx, "accounts": accounts, "data": data})
    if num_signers == 0 or num_signers > 64 or pos + num_signers * 64 > len(raw):
        raise TxParseError("signatures")
    first_sig = raw[pos:pos + 64]
    return {
        "version": 1,
        "signature": b58encode(first_sig),
        "keys": keys,
        "instructions": instructions,
    }


def extract_pump_creates_from_wire_tx(raw):
    tx = parse_solana_wire_transaction(raw)
    encoded_keys = [b58encode(x) for x in tx["keys"]]
    out = []
    for ix in tx["instructions"]:
        program_idx = ix["program_idx"]
        if program_idx >= len(encoded_keys) or encoded_keys[program_idx] != PUMP_PROGRAM:
            continue
        try:
            decoded = parse_create_instruction_data(ix["data"])
        except TxParseError:
            continue
        if not decoded:
            continue
        mint = ""
        if ix["accounts"] and ix["accounts"][0] < len(encoded_keys):
            mint = encoded_keys[ix["accounts"][0]]
        row = dict(decoded)
        row.update({"mint": mint, "signature": tx["signature"], "tx_version": tx["version"]})
        out.append(row)
    return out


def create_instruction_filters():
    filters = []
    for discriminator in (CREATE_DISCRIMINATOR, CREATE_V2_DISCRIMINATOR):
        filters.append({
            "programId": PUMP_PROGRAM,
            "memcmp": [{"offset": 0, "bytes": discriminator.hex(), "encoding": "hex"}],
        })
    return filters


class Recorder:
    def __init__(self, path):
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.out = open(path, "a", encoding="utf-8")
        self.seq = 0

    def emit(self, row):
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


def endpoint_with_key(endpoint, api_key):
    sep = "&" if urllib.parse.urlsplit(endpoint).query else "?"
    return endpoint + sep + urllib.parse.urlencode({"api-key": api_key})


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


async def supervise(name, factory, recorder, stop):
    while not stop.is_set():
        try:
            done = await factory()
            if done:
                return
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            recorder.event(name, "error", error=type(exc).__name__ + ":" + str(exc)[:160])
        try:
            await asyncio.wait_for(stop.wait(), 3)
        except asyncio.TimeoutError:
            pass


async def run(args):
    recorder = Recorder(args.out)
    stop = asyncio.Event()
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
                                                        args.helius_logs_max_mb * 1024 * 1024), recorder, stop)))
        if args.helius_transaction:
            tasks.append(asyncio.create_task(supervise(
                "helius-tx-processed", lambda: transaction_source(recorder, mainnet, stop,
                                                              args.helius_tx_max_mb * 1024 * 1024), recorder, stop)))
        if args.enable_preprocessed:
            tasks.append(asyncio.create_task(supervise(
                "helius-preprocessed",
                lambda: preprocessed_source(recorder, beta, stop, args.preprocessed_max_messages,
                                            args.preprocessed_max_credits), recorder, stop)))
        if args.enable_preconf:
            tasks.append(asyncio.create_task(supervise(
                "helius-preconf",
                lambda: preconf_source(recorder, beta, stop, args.preconf_max_messages,
                                       args.preconf_max_credits), recorder, stop)))
    else:
        recorder.event("run", "helius_disabled", reason="missing_env:" + args.helius_api_key_env)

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
    args = parser.parse_args()
    if args.enable_preprocessed and not (args.preprocessed_max_messages or args.preprocessed_max_credits):
        parser.error("preprocessed requires a message or credit cap")
    if args.enable_preconf and not (args.preconf_max_messages or args.preconf_max_credits):
        parser.error("preconf requires a message or credit cap")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
