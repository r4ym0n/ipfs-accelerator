"""Optional Helius preprocessed pump.fun create intake.

This is a paid pre-execution wire-transaction source. It is speculative evidence:
metadata may be prewarmed immediately, but token ownership still waits for a
confirmed launchpad/log/gRPC event.
"""
import asyncio
import json
import logging
import threading
import time
import urllib.parse

if __package__:
    from .fetchd_core import (KIND_METADATA, PUMP_GATEWAY, PUMP_MINT_AUTHORITY, PUMP_PROGRAM,
                              TRUST_SPECULATIVE, Signal, SourceSpec, endpoint_authority, now_ms,
                              split_ipfs_ref)
    from .fetchd_ingest import emit_signal
    from .fetchd_solana_tx import (TxParseError, UnsupportedTxVersion,
                                   extract_pump_creates_from_wire_tx)
else:
    from fetchd_core import (KIND_METADATA, PUMP_GATEWAY, PUMP_MINT_AUTHORITY, PUMP_PROGRAM,
                             TRUST_SPECULATIVE, Signal, SourceSpec, endpoint_authority, now_ms,
                             split_ipfs_ref)
    from fetchd_ingest import emit_signal
    from fetchd_solana_tx import (TxParseError, UnsupportedTxVersion,
                                  extract_pump_creates_from_wire_tx)

log = logging.getLogger("fetchd")


async def read_subscription_ack(ws, timeout=10):
    while True:
        raw = await asyncio.wait_for(ws.recv(), timeout)
        if isinstance(raw, bytes):
            continue
        msg = json.loads(raw)
        if msg.get("id") != 1:
            continue
        if "result" not in msg:
            raise ValueError("subscription rejected")
        return msg["result"]


def redacted_exception(exc, url):
    """Format an exception without repeating endpoint query credentials."""
    text = str(exc)
    try:
        parsed = urllib.parse.urlsplit(url)
        if parsed.query:
            text = text.replace(parsed.query, "<redacted-query>")
        for _key, value in urllib.parse.parse_qsl(parsed.query):
            if value:
                for variant in {value, urllib.parse.quote(value, safe=""), urllib.parse.quote_plus(value, safe="")}:
                    if variant:
                        text = text.replace(variant, "<redacted>")
        text = text.replace(url, endpoint_authority(url) or "<endpoint>")
    except ValueError:
        text = "<invalid-endpoint-error>"
    return type(exc).__name__ + ":" + text[:160]


class SolanaPreprocessedSource(threading.Thread):
    """Helius `preprocessedSubscribe` source filtered to pump create candidates."""

    source_spec = SourceSpec("solana", "websocket", ((KIND_METADATA, TRUST_SPECULATIVE),))

    def __init__(self, q, store, wss_url, name="solana-preprocessed"):
        super().__init__(daemon=True, name=name)
        self.q = q
        self.store = store
        self.wss_url = wss_url
        self.last_error = ""

    def connected(self):
        self.last_error = ""
        self.store.incr(self.name + "_connected")
        self.store.incr("feed_connections_solana_" + self.name)
        log.info("%s subscribed endpoint=%s", self.name, endpoint_authority(self.wss_url))

    def run(self):
        backoff = 1.0
        while True:
            try:
                asyncio.run(self.listen())
                self.last_error = "disconnected"
            except Exception as exc:  # noqa: BLE001
                self.last_error = redacted_exception(exc, self.wss_url)
            self.store.incr(self.name + "_errors")
            log.warning("%s reconnecting error=%s retry_s=%.0f", self.name, self.last_error, backoff)
            time.sleep(backoff)
            backoff = min(30.0, backoff * 2)

    def handle_frame(self, frame, received_ns=0):
        """Parse one binary preprocessed frame and emit speculative metadata signals."""
        if len(frame) < 73 or frame[0] != 1:
            self.store.incr(self.name + "_bad_frame")
            return
        tx_bytes = frame[73:]
        try:
            creates = extract_pump_creates_from_wire_tx(tx_bytes)
            parse_status = "ok"
        except UnsupportedTxVersion as exc:
            creates = []
            parse_status = "unsupported_" + str(exc)
        except TxParseError as exc:
            creates = []
            parse_status = "parse_" + str(exc)
        self.store.incr(self.name + "_frames")
        if parse_status != "ok":
            self.store.incr(self.name + "_" + parse_status)
        for ev in creates:
            mint = ev.get("mint") or ""
            uri = (ev.get("uri") or "").strip()
            if not mint or not uri:
                continue
            cid, path = split_ipfs_ref(uri)
            if not cid or path:
                self.store.incr(self.name + "_unsupported_metadata")
                continue
            signature = ev.get("signature") or ""
            self.store.incr(self.name + "_creates")
            signal = Signal(
                self.name, "solana", mint, mint, ev.get("symbol") or "",
                metadata_ref=uri, upstream_gateway=PUMP_GATEWAY,
                event_ts=int(time.time()), event_key=signature + ":" + mint,
                seen_ms=now_ms(), received_ns=received_ns or time.monotonic_ns(),
                kind=KIND_METADATA, trust=TRUST_SPECULATIVE, cid=cid,
            )
            emit_signal(self.q, self.store, self.name, signal)

    async def listen(self):
        import websockets
        async with websockets.connect(self.wss_url, ping_interval=20, ping_timeout=20,
                                      max_size=2 * 1024 * 1024) as ws:
            await ws.send(json.dumps({
                "jsonrpc": "2.0", "id": 1, "method": "preprocessedSubscribe",
                "params": {
                    "accountInclude": [],
                    "accountExclude": [],
                    "accountRequired": [PUMP_PROGRAM, PUMP_MINT_AUTHORITY],
                },
            }))
            await read_subscription_ack(ws)
            self.connected()
            async for raw in ws:
                if not isinstance(raw, bytes):
                    continue
                self.handle_frame(bytes(raw), time.monotonic_ns())
