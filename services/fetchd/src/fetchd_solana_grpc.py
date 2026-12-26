"""Yellowstone gRPC intake adapter for pump.fun create transactions."""
import logging
import struct
import threading
import time
import urllib.parse

if __package__:
    from .fetchd_core import (KIND_TOKEN_EVENT, PUMP_GATEWAY, PUMP_MINT_AUTHORITY, PUMP_PROGRAM,
                              TRUST_CONFIRMED, Signal, SourceSpec, b58encode, now_ms)
    from .fetchd_ingest import emit_signal
    from .fetchd_solana_tx import (PUMP_CREATE_INSTRUCTION_DISCRIMINATOR,
                                   PUMP_CREATE_V2_INSTRUCTION_DISCRIMINATOR)
else:
    from fetchd_core import (KIND_TOKEN_EVENT, PUMP_GATEWAY, PUMP_MINT_AUTHORITY, PUMP_PROGRAM,
                             TRUST_CONFIRMED, Signal, SourceSpec, b58encode, now_ms)
    from fetchd_ingest import emit_signal
    from fetchd_solana_tx import (PUMP_CREATE_INSTRUCTION_DISCRIMINATOR,
                                  PUMP_CREATE_V2_INSTRUCTION_DISCRIMINATOR)

log = logging.getLogger("fetchd")

CREATE_INSTRUCTION_DISCRIMINATOR = PUMP_CREATE_INSTRUCTION_DISCRIMINATOR
CREATE_V2_INSTRUCTION_DISCRIMINATOR = PUMP_CREATE_V2_INSTRUCTION_DISCRIMINATOR
CREATE_VARIANTS = {
    CREATE_INSTRUCTION_DISCRIMINATOR: ("create", 7),
    CREATE_V2_INSTRUCTION_DISCRIMINATOR: ("create_v2", 5),
}


def grpc_endpoint_target(endpoint):
    raw = (endpoint or "").strip()
    if "://" not in raw:
        raw = "https://" + raw
    u = urllib.parse.urlsplit(raw)
    if (u.scheme != "https" or not u.hostname or u.username is not None or u.password is not None
            or u.path not in ("", "/") or u.query or u.fragment or any(ch.isspace() for ch in raw)):
        raise ValueError("expected https gRPC endpoint without credentials, path or query")
    return u.hostname + ":" + str(u.port or 443)


def read_anchor_string(data, offset):
    length = struct.unpack_from("<I", data, offset)[0]
    offset += 4
    if len(data) < offset + length:
        raise ValueError("truncated_anchor_string")
    value = data[offset:offset + length].decode("utf-8", "replace")
    return value, offset + length


def decode_create_instruction(data, keys, account_indexes, user_index):
    offset = 8
    name, offset = read_anchor_string(data, offset)
    symbol, offset = read_anchor_string(data, offset)
    uri, offset = read_anchor_string(data, offset)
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
    """Extract pump.fun create/create_v2 rows from one Yellowstone transaction update."""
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
        if ix.program_id_index >= len(keys) or b58encode(keys[ix.program_id_index]) != PUMP_PROGRAM:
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
        except (IndexError, struct.error, ValueError) as exc:
            row["decode_error"] = type(exc).__name__
        out.append(row)
    return out


def subscribe_request(geyser_pb2):
    return geyser_pb2.SubscribeRequest(
        transactions={
            "pump_create_candidates": geyser_pb2.SubscribeRequestFilterTransactions(
                vote=False,
                failed=False,
                account_include=[PUMP_PROGRAM],
                account_required=[PUMP_PROGRAM, PUMP_MINT_AUTHORITY],
            )
        },
        commitment=geyser_pb2.CommitmentLevel.PROCESSED,
    )


class SolanaGrpcSource(threading.Thread):
    """Filtered Yellowstone/LaserStream gRPC create intake.

    Uses the same processed-level evidence as Solana logsSubscribe. Admission and
    token dedupe decide the race winner downstream; this adapter does not pre-bind
    or download content itself.
    """
    source_spec = SourceSpec("solana", "grpc", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    def __init__(self, q, store, endpoint, token, name="solana-grpc"):
        super().__init__(daemon=True, name=name)
        if not token:
            raise ValueError("solana gRPC token is required")
        self.q = q
        self.store = store
        self.endpoint = endpoint.strip() if "://" in (endpoint or "") else "https://" + endpoint.strip()
        self.target = grpc_endpoint_target(endpoint)
        self.token = token
        self.last_error = ""

    def connected(self):
        log.info("%s grpc subscribed", self.name)

    def run(self):
        while True:
            try:
                import asyncio
                asyncio.run(self.listen())
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr(self.name + "_errors")
                log.warning("%s grpc reconnect error=%s", self.name, str(e)[:120])
                time.sleep(3)

    async def listen(self):
        try:
            import grpc
            import geyser_pb2
            import geyser_pb2_grpc
        except ImportError as exc:
            raise RuntimeError("solana gRPC requires grpcio and generated protobuf modules") from exc

        metadata = grpc.metadata_call_credentials(
            lambda _ctx, callback: callback((("x-token", self.token),), None)
        )
        creds = grpc.composite_channel_credentials(grpc.ssl_channel_credentials(), metadata)
        options = [
            ("grpc.keepalive_time_ms", 30000),
            ("grpc.keepalive_timeout_ms", 10000),
            ("grpc.keepalive_permit_without_calls", True),
            ("grpc.http2.min_time_between_pings_ms", 10000),
            ("grpc.max_receive_message_length", 16 * 1024 * 1024),
        ]
        async with grpc.aio.secure_channel(self.target, creds, options=options) as channel:
            stub = geyser_pb2_grpc.GeyserStub(channel)
            request = subscribe_request(geyser_pb2)
            self.connected()
            async for update in stub.Subscribe(iter([request])):
                received = time.monotonic_ns()
                for row in extract_creates(update):
                    mint = row.get("mint") or ""
                    uri = (row.get("uri") or "").strip()
                    if not mint or not uri:
                        self.store.incr(self.name + "_skipped_incomplete")
                        continue
                    self.store.incr("feed_events_solana_" + self.name)
                    cand = Signal(self.name, "solana", mint, mint, row.get("symbol") or "",
                                  metadata_ref=uri, upstream_gateway=PUMP_GATEWAY,
                                  event_ts=int(time.time()),
                                  event_key=str(row.get("signature") or "") + ":" + mint,
                                  seen_ms=now_ms(), received_ns=received)
                    emit_signal(self.q, self.store, self.name, cand)
