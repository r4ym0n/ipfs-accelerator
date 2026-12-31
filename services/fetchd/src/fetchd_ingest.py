"""Launchpad, chain and polling input adapters."""
import http.client
import ipaddress
import json
import logging
import threading
import time
import urllib.parse
from dataclasses import replace

if __package__:
    from .fetchd_core import *  # noqa: F401,F403
    from .fetchd_transport import bsc_rpc, json_get, post_json, unix_post
else:
    from fetchd_core import *  # noqa: F401,F403
    from fetchd_transport import bsc_rpc, json_get, post_json, unix_post

log = logging.getLogger("fetchd")
def emit_signal(q, store, source_name, cand):
    """Validate one intake signal, then use the single admission boundary."""
    result = store.admission(q, cand, counter_source=source_name)
    token = cand.token or cand.key
    if result.reason == "duplicate_token":
        log.info("candidate dup source=%s chain=%s token=%s first=%s lag_ms=%d",
                 cand.source, cand.chain, token[:80], result.first_source, result.lag_ms)
    elif result.reason == "takeover":
        log.info("candidate takeover source=%s chain=%s token=%s first=%s failed",
                 cand.source, cand.chain, token[:80], result.first_source)
    elif result.reason == "queue_full":
        log.warning("queue full; dropped candidate source=%s chain=%s token=%s",
                    cand.source, cand.chain, token[:80])
    if result.accepted:
        log.info("candidate source=%s chain=%s token=%s symbol=%s image=%s metadata=%s",
                 cand.source, cand.chain, token[:80], cand.symbol[:40],
                 describe_ref(cand.image_ref), describe_ref(cand.metadata_ref))
    return result.accepted

def emit_candidate(q, store, source_name, cand):
    return emit_signal(q, store, source_name, cand)

def source_endpoint(src):
    for attr in ("wss_url", "endpoint", "base_url"):
        value = getattr(src, attr, "")
        if value:
            return value
    args = getattr(src, "args", None)
    if args:
        if getattr(src, "name", "") == "bsc-flap-rpc":
            return getattr(args, "bsc_rpc", "")
        if getattr(src, "name", "") == "shrine-bnb":
            return getattr(args, "shrine_bnb_ws", "")
        if getattr(src, "name", "") == "fourmeme":
            return getattr(args, "fourmeme_base", "https://four.meme/meme-api/v1")
    return ""

def source_chain(name):
    if name.startswith(("pumpdev", "pumpportal", "solana")):
        return "solana"
    if name.startswith(("bsc", "shrine", "fourmeme")):
        return "bsc"
    if name.startswith("robinhood"):
        return "robinhood"
    return "unknown"

def source_kind(src):
    if isinstance(src, SignalStreamSource):
        return "ndjson_stream"
    endpoint = source_endpoint(src)
    if endpoint.startswith(("ws://", "wss://")) or getattr(src, "wss_url", ""):
        return "websocket"
    if getattr(src, "name", "").endswith("-rpc"):
        return "rpc_poll"
    if isinstance(src, PollingSource):
        return "poll"
    return "unknown"

def describe_source(src):
    name = getattr(src, "name", type(src).__name__)
    spec = getattr(src, "source_spec", None)
    chain = spec.chain if spec else source_chain(name)
    transport = spec.transport if spec else source_kind(src)
    row = dict(source=name, chain=chain, kind=transport, status="starting")
    if spec:
        row["signals"] = [kind + "/" + trust for kind, trust in spec.signals]
        row["binds_tokens"] = spec.binds_tokens
    endpoint = endpoint_authority(source_endpoint(src))
    if endpoint:
        row["endpoint"] = endpoint
    return row

def register_sources(sources):
    for src in sources:
        spec = getattr(src, "source_spec", None)
        store = getattr(src, "store", None)
        if spec and store is not None:
            names = {getattr(src, "name", type(src).__name__), *getattr(src, "signal_sources", ())}
            for name in names:
                store.register_source(name, spec)

def source_startup(sources):
    log.info("feed sources=%s", json.dumps([describe_source(src) for src in sources], separators=(",", ":")))

class PollingSource(threading.Thread):
    def __init__(self, name, interval, q, store):
        super().__init__(daemon=True, name=name)
        self.interval = interval
        self.q = q
        self.store = store
        self.last_error = ""

    def emit(self, cand):
        return emit_signal(self.q, self.store, self.name, cand)

    def run(self):
        log.info("source started name=%s interval=%ss", self.name, self.interval)
        last_error_log = 0.0
        while True:
            try:
                self.tick()
                self.last_error = ""
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr(self.name + "_errors")
                if time.time() - last_error_log > 30:
                    log.warning("source error name=%s error=%s", self.name, self.last_error)
                    last_error_log = time.time()
            time.sleep(self.interval)

    def tick(self):
        raise NotImplementedError


def int_row(row, name):
    try:
        return int(row.get(name) or 0)
    except (TypeError, ValueError, OverflowError):
        return 0


def stream_signal(row, default_chain="bsc", default_source="newblock"):
    """Convert one trusted local NDJSON row to the first-layer Signal contract."""
    if not isinstance(row, dict) or row.get("type") != "signal":
        return None
    kind = row.get("kind") if isinstance(row.get("kind"), str) else ""
    trust = row.get("trust") if isinstance(row.get("trust"), str) else ""
    # This loopback transport is only for unbound adapter hints. A confirmed
    # token binding must enter through a source that validates that evidence;
    # calldata/NewBlock adapters must never mint token ownership here.
    if kind not in SIGNAL_KINDS or trust not in (TRUST_SPECULATIVE, TRUST_HINT):
        return None
    cid = row.get("cid") if isinstance(row.get("cid"), str) else ""
    if cid and not supported_root(cid):
        return None
    image_ref = row.get("image_ref") if isinstance(row.get("image_ref"), str) else ""
    metadata_ref = row.get("metadata_ref") if isinstance(row.get("metadata_ref"), str) else ""
    ref_key = ""
    for ref in (metadata_ref, image_ref):
        ref_cid, _ = split_ipfs_ref(ref)
        if ref_cid:
            ref_key = ref_cid
            break
    key = row.get("key") or row.get("tx_hash") or row.get("request_id") or cid or ref_key
    if not isinstance(key, str) or not key or len(key) > 256:
        return None
    event_key = row.get("event_key") if isinstance(row.get("event_key"), str) and row.get("event_key") else key
    seen_ms = int_row(row, "seen_ms") or int_row(row, "observed_ms") or now_ms()
    return Signal(
        source=row.get("source") if isinstance(row.get("source"), str) and row.get("source") else default_source,
        chain=row.get("chain") if isinstance(row.get("chain"), str) and row.get("chain") else default_chain,
        key=key, event_key=event_key, seen_ms=seen_ms, received_ns=time.monotonic_ns(),
        image_ref=image_ref,
        metadata_ref=metadata_ref,
        upstream_gateway=row.get("upstream_gateway") if isinstance(row.get("upstream_gateway"), str) else "",
        event_ts=int_row(row, "event_ts"), kind=kind, trust=trust, cid=cid,
    )


def loopback_http_parts(url):
    u = urllib.parse.urlsplit(url)
    if u.scheme != "http" or not u.hostname or u.username is not None or u.password is not None:
        raise ValueError("expected loopback http URL")
    if u.hostname.lower() != "localhost":
        try:
            addr = ipaddress.ip_address(u.hostname)
        except ValueError as exc:
            raise ValueError("expected loopback http URL") from exc
        if not addr.is_loopback:
            raise ValueError("expected loopback http URL")
    path = u.path or "/"
    if u.query:
        path += "?" + u.query
    return u, path


class SignalStreamSource(threading.Thread):
    """Consume a local first-layer adapter's NDJSON stream into unified admission.

    The stream is intentionally loopback-only. It carries already decoded signals;
    this class does not parse chain transactions or create token ownership.
    """

    def __init__(self, q, store, url, name="bsc-newblock", chain="bsc", default_source="newblock",
                 kinds=None, fixed_source=False):
        super().__init__(daemon=True, name=name)
        self.q = q
        self.store = store
        self.endpoint = url
        self.chain = chain
        self.default_source = default_source
        self.fixed_source = fixed_source
        self.signal_sources = (default_source,)
        kinds = tuple(kinds or SIGNAL_KINDS)
        self.source_spec = SourceSpec(chain, "ndjson_stream", tuple(
            (kind, trust) for kind in kinds for trust in (TRUST_SPECULATIVE, TRUST_HINT)
        ))
        self.last_error = ""
        loopback_http_parts(url)

    def emit(self, signal):
        return emit_signal(self.q, self.store, self.name, signal)

    def connected(self):
        self.last_error = ""
        self.store.incr(self.name + "_connected")
        self.store.incr("feed_connections_" + self.chain + "_" + self.name)
        log.info("signal stream connected source=%s endpoint=%s", self.name,
                 endpoint_authority(self.endpoint))

    def parse_signal(self, row):
        signal = stream_signal(row, default_chain=self.chain, default_source=self.default_source)
        if signal is not None and self.fixed_source:
            signal = replace(signal, source=self.default_source)
        return signal

    def listen(self):
        u, path = loopback_http_parts(self.endpoint)
        conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=30)
        try:
            conn.request("GET", path, headers={"Accept": "application/x-ndjson", **UA})
            res = conn.getresponse()
            if res.status != 200:
                raise ValueError("stream status " + str(res.status))
            # The connection timeout also applies to reads. The Go producer emits
            # heartbeats more often than this, so a read timeout means the stream stalled.
            self.connected()
            while True:
                line = res.readline(65537)
                if not line:
                    raise EOFError("stream closed")
                if len(line) > 65536:
                    raise ValueError("stream line too large")
                try:
                    row = json.loads(line)
                    signal = self.parse_signal(row)
                except (TypeError, ValueError, json.JSONDecodeError):
                    self.store.incr(self.name + "_bad_signal")
                    continue
                if signal is None:
                    continue
                platform = row.get("platform") if isinstance(row.get("platform"), str) else ""
                log.info("intake signal source=%s platform=%s kind=%s trust=%s cid=%s key=%s",
                         signal.source, platform, signal.kind, signal.trust,
                         signal.cid[:16], signal.key[:80])
                self.emit(signal)
        finally:
            conn.close()

    def run(self):
        backoff = 1.0
        log.info("source started name=%s endpoint=%s", self.name, endpoint_authority(self.endpoint))
        while True:
            try:
                self.listen()
                self.last_error = "disconnected"
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
            self.store.incr(self.name + "_errors")
            log.warning("signal stream reconnecting source=%s error=%s retry_s=%.0f",
                        self.name, self.last_error, backoff)
            time.sleep(backoff)
            backoff = min(30.0, backoff * 2)

def want_peer_source(peer):
    text = "".join(ch for ch in str(peer or "") if ch.isalnum())[:80]
    return "want-" + (text or "unknown")


class WantSignalSource(threading.Thread):
    """Poll the private engine wantfeed and admit exact-CID demand hints.

    The Bitswap wantlist is evidence of demand only. It never creates token
    ownership; every CID stays an unbound hint and is bounded by unified admission.
    """

    source_spec = SourceSpec("bitswap", "wantlist", ((KIND_UNKNOWN, TRUST_HINT),))

    def __init__(self, q, store, socket_path, wait_ms=500, limit=128):
        super().__init__(daemon=True, name="want-have")
        self.q = q
        self.store = store
        self.socket_path = socket_path
        self.wait_ms = max(0, min(1000, int(wait_ms)))
        self.limit = max(1, min(512, int(limit)))
        self.last_error = ""
        self.registered_peers = set()
        self.last_dropped = 0
        self.was_connected = False

    def signal(self, row):
        if not isinstance(row, dict):
            return None
        peer = row.get("peer") if isinstance(row.get("peer"), str) else ""
        cid = row.get("cid") if isinstance(row.get("cid"), str) else ""
        if not peer or not supported_root(cid):
            return None
        source = want_peer_source(peer)
        key = source + ":" + cid
        seen = int_row(row, "observed_ms") or now_ms()
        received = time.monotonic_ns()
        if seen:
            received -= int(min(60000, max(0, now_ms() - seen)) * 1e6)
        return Signal(
            source=source, chain="bitswap", key=key, event_key=key,
            seen_ms=seen, received_ns=received,
            kind=KIND_UNKNOWN, trust=TRUST_HINT, cid=cid,
        )

    def handle_row(self, row):
        sig = self.signal(row)
        if sig is None:
            self.store.incr(self.name + "_bad_signal")
            return None
        if sig.source not in self.registered_peers:
            self.store.register_source(sig.source, self.source_spec)
            self.registered_peers.add(sig.source)
        return self.store.admission(self.q, sig)

    def poll_once(self):
        query = urllib.parse.urlencode({"wait_ms": self.wait_ms, "limit": self.limit})
        raw = unix_post(self.socket_path, "/v1/want-signals?" + query, None, {},
                        self.wait_ms / 1000 + 1.5, 65536, method="GET")
        data = json.loads(raw.decode("utf-8"))
        if not data.get("enabled"):
            raise ValueError("engine wantfeed disabled")
        dropped = int_row(data, "dropped")
        if dropped < self.last_dropped:
            self.last_dropped = 0
        if dropped > self.last_dropped:
            self.store.incr(self.name + "_queue_dropped", dropped - self.last_dropped)
            self.last_dropped = dropped
        rows = data.get("signals")
        if not isinstance(rows, list):
            rows = []
        if not self.was_connected:
            self.was_connected = True
            self.last_error = ""
            self.store.incr(self.name + "_connected")
            log.info("wantfeed connected source=%s", self.name)
        now = now_ms()
        for row in rows:
            seen = int_row(row, "observed_ms") if isinstance(row, dict) else 0
            if seen and now - seen > 60000:
                self.store.incr(self.name + "_stale_signal")
                continue
            self.handle_row(row)
        return len(rows)

    def run(self):
        backoff = 0.2
        log.info("source started name=%s endpoint=private-engine", self.name)
        while True:
            try:
                self.poll_once()
                backoff = 0.2
            except Exception as e:  # noqa: BLE001
                self.was_connected = False
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr(self.name + "_errors")
                log.warning("wantfeed reconnecting source=%s error=%s retry_s=%.1f",
                            self.name, self.last_error, backoff)
                time.sleep(backoff)
                backoff = min(2.0, backoff * 2)


class SolanaChordSource(PollingSource):
    signal_sources = ("chord-new",)
    source_spec = SourceSpec("solana", "poll", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    def tick(self):
        url = self.base_url + "/v1/chains/solana/tokens?" + urllib.parse.urlencode(
            {"sort": "new", "limit": self.limit})
        data = json_get(url)
        items = data.get("tokens", [])
        if self.delta and self.initial is None:
            if items:
                self.initial = {(t.get("token"), (t.get("image") or "").strip()) for t in items}
            return
        for t in items:
            image = (t.get("image") or "").strip()
            mint = t.get("token") or ""
            if not image or not mint or (self.delta and (mint, image) in self.initial):
                continue
            self.emit(Signal("chord-new", "solana", mint, mint,
                                t.get("symbol") or "", image_ref=image,
                                event_ts=int(data.get("updatedAt") or time.time())))

    def __init__(self, q, store, interval=10, limit=100, base_url=CHORD, delta=False):
        self.delta = delta
        self.initial = None
        self.limit = limit
        self.base_url = base_url.rstrip("/")
        super().__init__("solana", interval, q, store)

class RobinhoodChordSource(PollingSource):
    signal_sources = ("chord-rh",)
    source_spec = SourceSpec("robinhood", "poll", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    def tick(self):
        url = self.base_url + "/v1/rh/tokens?" + urllib.parse.urlencode({"limit": self.limit})
        data = json_get(url)
        for t in data.get("tokens", []):
            image = (t.get("logoURI") or "").strip()
            addr = t.get("address") or ""
            token_tags = {str(x).lower() for x in (t.get("tags") or [])}
            if self.tags and not (self.tags & token_tags):
                continue
            if not image or not addr:
                continue
            self.emit(Signal("chord-rh", "robinhood", addr.lower(), addr,
                                t.get("symbol") or "", image_ref=image,
                                event_ts=int(t.get("lastTradeTs") or time.time())))

    def __init__(self, q, store, interval=60, limit=200, base_url=CHORD, tags=("meme",)):
        self.limit = limit
        self.base_url = base_url.rstrip("/")
        self.tags = {x.lower() for x in tags if x}
        super().__init__("robinhood", interval, q, store)

def flap_candidate_from_log(ev):
    key = "{}:{}".format(ev.get("transactionHash", ""), ev.get("logIndex", "0x0"))
    data = ev.get("data", "")
    meta = (abi_str(data, 6) or "").strip()
    if not meta:
        return None
    block_ts = int(word(data, 0) or "0", 16)
    token_word = word(data, 3)
    token = "0x" + token_word[-40:] if token_word else key
    symbol = abi_str(data, 5) or ""
    return Signal("bsc-flap", "bsc", token.lower(), token, symbol,
                     metadata_ref=meta, upstream_gateway=FLAP_GATEWAY,
                     event_ts=block_ts, event_key=key)

class BscFlapSource(PollingSource):
    source_spec = SourceSpec("bsc", "rpc_poll", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    def __init__(self, q, store, rpc_url=DEFAULT_BSC_RPC, interval=0.35, lookback=1200):
        self.rpc_url = rpc_url
        self.lookback = lookback
        self.next_from = None
        self.seen_events = set()
        super().__init__("bsc-flap", interval, q, store)

    def tick(self):
        cur = int(bsc_rpc(self.rpc_url, "eth_blockNumber", []), 16)
        if self.next_from is None:
            from_block = max(0, cur - self.lookback)
        else:
            # 5 个区块的 overlap 用来吃小 reorg；事件级 dedupe 会过滤重复。
            from_block = max(0, self.next_from - 5)
        logs = bsc_rpc(self.rpc_url, "eth_getLogs", [{
            "address": FLAP_PORTAL,
            "topics": [FLAP_TOPIC0],
            "fromBlock": hex(from_block),
            "toBlock": hex(cur),
        }])
        first_scan = self.next_from is None
        self.next_from = cur + 1
        emitted = 0
        for ev in logs:
            ev_key = "{}:{}".format(ev.get("transactionHash", ""), ev.get("logIndex", "0x0"))
            if ev_key in self.seen_events:
                continue
            self.seen_events.add(ev_key)
            if len(self.seen_events) > 20000:
                self.seen_events = set(list(self.seen_events)[-10000:])
            cand = flap_candidate_from_log(ev)
            if cand and self.emit(cand):
                emitted += 1
        if first_scan:
            log.info("bsc initial scan from=%d to=%d logs=%d emitted=%d", from_block, cur, len(logs), emitted)
        elif emitted:
            log.info("bsc scan from=%d to=%d logs=%d emitted=%d", from_block, cur, len(logs), emitted)

class BscFlapWSSource(threading.Thread):
    """BSC websocket 订阅；失败会退避重连。比 HTTP polling 少一跳。"""
    signal_sources = ("bsc-flap",)
    source_spec = SourceSpec("bsc", "websocket", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    def __init__(self, q, store, wss_url):
        super().__init__(daemon=True, name="bsc-flap-ws")
        self.q = q
        self.store = store
        self.wss_url = wss_url
        self.last_error = ""

    def run(self):
        while True:
            try:
                import asyncio
                asyncio.run(self.listen())
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr("bsc_ws_errors")
                log.warning("bsc ws reconnect error=%s", str(e)[:120])
                time.sleep(3)

    async def listen(self):
        import websockets
        async with websockets.connect(self.wss_url, ping_interval=20, ping_timeout=20,
                                      max_size=2 * 1024 * 1024) as ws:
            payload = {"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe",
                       "params": ["logs", {"address": FLAP_PORTAL, "topics": [FLAP_TOPIC0]}]}
            await ws.send(json.dumps(payload))
            log.info("bsc ws subscribed")
            async for raw in ws:
                msg = json.loads(raw)
                result = (msg.get("params") or {}).get("result")
                if not isinstance(result, dict) or "data" not in result:
                    continue
                cand = flap_candidate_from_log(result)
                if cand:
                    emit_signal(self.q, self.store, "bsc-flap-ws", cand)

class PumpPortalWSSource(threading.Thread):
    """PumpPortal/PumpDev 风格 new-token websocket。事件里通常有 mint/name/symbol/uri。"""
    source_spec = SourceSpec("solana", "websocket", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    default_source_name = "pumpportal-ws"

    def __init__(self, q, store, wss_url, name=None):
        self.source_name = name or self.default_source_name
        super().__init__(daemon=True, name=self.source_name)
        self.q = q
        self.store = store
        self.wss_url = wss_url
        self.last_error = ""

    def run(self):
        while True:
            try:
                import asyncio
                asyncio.run(self.listen())
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr("solana_ws_errors")
                log.warning("solana ws reconnect error=%s", str(e)[:120])
                time.sleep(3)

    async def listen(self):
        import websockets
        async with websockets.connect(self.wss_url, ping_interval=20, ping_timeout=20,
                                      max_size=2 * 1024 * 1024) as ws:
            await ws.send(json.dumps({"method": "subscribeNewToken"}))
            log.info("solana ws subscribed")
            async for raw in ws:
                try:
                    event = json.loads(raw)
                except Exception as e:  # noqa: BLE001
                    self.store.incr("solana_ws_bad_json")
                    log.warning("solana ws bad json error=%s", str(e)[:120])
                    continue
                if event.get("type") and not event.get("txType"):
                    continue
                if event.get("txType") not in (None, "create"):
                    continue
                mint = event.get("mint") or event.get("token") or ""
                uri = (event.get("uri") or event.get("metadataUri") or event.get("metadata_uri") or "").strip()
                image = (event.get("image") or "").strip()
                if not mint or not (uri or image):
                    continue
                cand = Signal(self.source_name, "solana", mint, mint,
                                 event.get("symbol") or "", image_ref=image,
                                 metadata_ref=uri, upstream_gateway=PUMP_GATEWAY,
                                 event_ts=int(time.time()),
                                 event_key=str(event.get("signature") or mint))
                emit_signal(self.q, self.store, self.source_name, cand)

def shrine_candidate(ev, chain="bsc", source="shrine-bnb", *, allow_hint=False):
    """Shrine launch 事件 → Signal。只要带 IPFS metadata 的 new_launch（Flap 的 meta 字段）。"""
    if not isinstance(ev, dict) or ev.get("type") != "new_launch":
        return None
    token = (ev.get("token") or "").strip().lower()
    meta = (ev.get("meta") or ev.get("metaUri") or "").strip()
    if not token:
        return None
    image = event_image(ev)
    if not cid_from_ref(meta):
        # Only the field feed can consume an unbound, image-only notice.
        if allow_hint and image:
            return Signal(source, chain, token, token, "", image_ref=image, kind=KIND_IMAGE, trust=TRUST_HINT)
        return None
    protocol = (ev.get("protocol") or ev.get("launchpad") or "").upper()
    return Signal(source, chain, token, token, ev.get("symbol") or "",
                     image_ref=image, metadata_ref=meta, upstream_gateway=FLAP_GATEWAY if protocol == "FLAP" else "",
                     event_ts=int(ev.get("timestamp") or 0), event_key=str(ev.get("txHash") or token))

class SolanaLogsWSSource(threading.Thread):
    """标准 Solana JSON-RPC WebSocket，按 pump.fun mint-authority PDA 过滤创建日志。

    这是 confirmed/processed 日志过滤，不是未确认 mempool/pending 流。
    """
    source_spec = SourceSpec("solana", "websocket", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    def __init__(self, q, store, wss_url, name="solana-logs-ws"):
        super().__init__(daemon=True, name=name)
        self.q = q
        self.store = store
        self.wss_url = wss_url
        self.last_error = ""

    @staticmethod
    def subscription_params():
        return [{"mentions": [PUMP_MINT_AUTHORITY]}, {"commitment": "processed"}]

    def connected(self):
        log.info("%s subscribed", self.name)

    def run(self):
        while True:
            try:
                import asyncio
                asyncio.run(self.listen())
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr(self.name + "_errors")
                log.warning("%s reconnect error=%s", self.name, str(e)[:120])
                time.sleep(3)

    async def listen(self):
        import asyncio
        import websockets
        async with websockets.connect(self.wss_url, ping_interval=20, ping_timeout=20,
                                      max_size=2 * 1024 * 1024) as ws:
            await ws.send(json.dumps({
                "jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
                "params": self.subscription_params(),
            }))
            subscription = None
            while subscription is None:
                ack = json.loads(await asyncio.wait_for(ws.recv(), 10))
                if ack.get("id") == 1:
                    if "result" not in ack:
                        raise ValueError("subscription rejected")
                    subscription = ack["result"]
            self.connected()
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except ValueError:
                    self.store.incr(self.name + "_bad_json")
                    continue
                params = msg.get("params") or {}
                if params.get("subscription") != subscription:
                    continue
                result = params.get("result") or {}
                value = result.get("value") or {}
                if value.get("err") is not None:
                    continue
                events = pump_create_events_from_logs(value.get("logs"))
                signature = str(value.get("signature") or "")
                received = time.monotonic_ns()
                for mint, uri in events:
                    cand = Signal(self.name, "solana", mint, mint, "",
                                     metadata_ref=uri, upstream_gateway=PUMP_GATEWAY,
                                     event_ts=int(time.time()),
                                     event_key=signature + ":" + mint,
                                     seen_ms=now_ms(), received_ns=received)
                    emit_signal(self.q, self.store, self.name, cand)

class ShrineLaunchWSSource(threading.Thread):
    """发射台 launch 流（Shrine，免 key）。连上后会先补发最近一条事件，靠去重吸收。
    与 BSC 链上 TokenCreated 订阅并存：两路按 token 去重，谁先到用谁。"""
    source_spec = SourceSpec("bsc", "websocket", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    def __init__(self, q, store, wss_url, chain="bsc", name="shrine-bnb"):
        super().__init__(daemon=True, name=name)
        self.q = q
        self.store = store
        self.wss_url = wss_url
        self.chain = chain
        self.source_spec = SourceSpec(chain, "websocket", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))
        self.last_error = ""

    def run(self):
        while True:
            try:
                import asyncio
                asyncio.run(self.listen())
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr(self.name + "_ws_errors")
                log.warning("%s ws reconnect error=%s", self.name, str(e)[:120])
                time.sleep(3)

    async def listen(self):
        import websockets
        async with websockets.connect(self.wss_url, ping_interval=20, ping_timeout=20,
                                      max_size=2 * 1024 * 1024) as ws:
            log.info("%s ws connected", self.name)
            async for raw in ws:
                try:
                    ev = json.loads(raw)
                except ValueError:
                    self.store.incr(self.name + "_bad_json")
                    continue
                cand = shrine_candidate(ev, self.chain, self.name)
                if cand:
                    emit_signal(self.q, self.store, self.name, cand)
                elif isinstance(ev, dict) and ev.get("type") == "new_launch":
                    self.store.incr(self.name + "_skipped_non_ipfs")

class FourMemeSource(PollingSource):
    """Four.meme 新币轮询。注意：平台可能有 Cloudflare/地域 403，默认可关。"""
    source_spec = SourceSpec("bsc", "poll", ((KIND_TOKEN_EVENT, TRUST_CONFIRMED),))

    def tick(self):
        payload = {"type": "NEW", "listType": "NOR", "pageIndex": 1,
                   "pageSize": self.limit, "status": "ALL", "sort": "DESC"}
        data = post_json(self.base_url + "/public/token/search", payload)
        rows = (data.get("data") or {}).get("list") or (data.get("data") or {}).get("records") or []
        if isinstance(data.get("data"), list):
            rows = data["data"]
        for t in rows:
            if not isinstance(t, dict):
                continue
            addr = (t.get("address") or t.get("tokenAddress") or "").lower()
            image = (t.get("imgUrl") or t.get("image") or t.get("logo") or "").strip()
            if addr and image:
                self.emit(Signal("fourmeme", "bsc", addr, addr,
                                    t.get("symbol") or t.get("shortName") or "",
                                    image_ref=image,
                                    event_ts=int(t.get("createTime") or time.time())))

    def __init__(self, q, store, interval=15, limit=50,
                 base_url="https://four.meme/meme-api/v1"):
        self.limit = limit
        self.base_url = base_url.rstrip("/")
        super().__init__("fourmeme", interval, q, store)
