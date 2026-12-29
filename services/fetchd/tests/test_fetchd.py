import base64
import json
import pytest
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import fetchd
import fetchd_control
import fetchd_ingest
import fetchd_processor
import fetchd_transport
import fetchd_control
import fetchd_solana_preprocessed
import fetchd_solana_tx

CID = "bafkreibwjuzzns6yf4wytfr5nk6vujb4yja4iejff2k76nshn2z5jkmiy4"


def zpad_hex(n):
    return f"{n:064x}"


def enc_str(s):
    raw = s.encode()
    pad = (32 - len(raw) % 32) % 32
    return zpad_hex(len(raw)) + raw.hex() + "00" * pad


def flap_data(ts=1770000000, token="0x000000000000000000000000000000000000abcd",
              name="Name", symbol="SYM", meta="ipfs://" + CID):
    head_len = 7 * 32
    chunks = [enc_str(name), enc_str(symbol), enc_str(meta)]
    offsets = []
    pos = head_len
    for c in chunks:
        offsets.append(pos)
        pos += len(c) // 2
    words = [
        zpad_hex(ts),
        zpad_hex(0),
        zpad_hex(1),
        zpad_hex(int(token, 16)),
        zpad_hex(offsets[0]),
        zpad_hex(offsets[1]),
        zpad_hex(offsets[2]),
    ]
    return "0x" + "".join(words) + "".join(chunks)



def shortvec(value):
    out = b""
    while True:
        byte = value & 0x7f
        value >>= 7
        out += bytes([byte | (0x80 if value else 0)])
        if not value:
            return out


def create_wire_data(uri="ipfs://" + CID, symbol="SYM"):
    def field(text):
        raw = text.encode()
        return len(raw).to_bytes(4, "little") + raw
    return (fetchd_solana_tx.PUMP_CREATE_INSTRUCTION_DISCRIMINATOR
            + field("Name") + field(symbol) + field(uri) + b"c" * 32)


def synthetic_create_tx(uri="ipfs://" + CID, version=None):
    mint = b"m" * 32
    pump = fetchd.b58decode(fetchd.PUMP_PROGRAM)
    data = create_wire_data(uri)
    message = b""
    if version == 0:
        message += b"\x80"
    message += bytes([1, 0, 0])
    message += shortvec(2) + mint + pump
    message += b"b" * 32
    message += shortvec(1)
    message += bytes([1])
    message += shortvec(1) + bytes([0])
    message += shortvec(len(data)) + data
    return shortvec(1) + b"s" * 64 + message, fetchd.b58encode(mint)


def test_solana_wire_create_parser_legacy_and_v0():
    for version in ("legacy", 0):
        raw, mint = synthetic_create_tx(version=None if version == "legacy" else 0)
        rows = fetchd_solana_tx.extract_pump_creates_from_wire_tx(raw)
        assert len(rows) == 1
        assert rows[0]["mint"] == mint
        assert rows[0]["uri"] == "ipfs://" + CID
        assert rows[0]["symbol"] == "SYM"
        assert rows[0]["tx_version"] == version


def test_preprocessed_source_declares_only_speculative_metadata(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    source = fetchd_solana_preprocessed.SolanaPreprocessedSource(queue.Queue(), store, "wss://beta.helius-rpc.com/")
    assert source.source_spec.signals == ((fetchd.KIND_METADATA, fetchd.TRUST_SPECULATIVE),)
    assert not source.source_spec.binds_tokens
    store.register_source(source.name, source.source_spec)
    sig = fetchd.Signal(source.name, "solana", "mint", "mint", metadata_ref="ipfs://" + CID,
                        kind=fetchd.KIND_METADATA, trust=fetchd.TRUST_SPECULATIVE)
    assert store.validate_source_shape(sig)



def test_ipfs_cat_bounds_http_response_read(monkeypatch):
    reads = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self, n=-1):
            reads.append(n)
            return b"x" * n

    monkeypatch.setattr(fetchd_transport.urllib.request, "urlopen", lambda *args, **kwargs: Response())
    with pytest.raises(ValueError, match="cat_too_large"):
        fetchd.ipfs_cat("http://kubo.example", CID, max_bytes=16)
    assert reads == [17]

def test_preprocessed_frame_emits_speculative_metadata_to_prewarmer(tmp_path):
    import queue

    class HintSink:
        def __init__(self):
            self.calls = []

        def offer_with_upstream(self, ref, upstream="", meta=True, kind=None):
            self.calls.append((ref, upstream, meta, kind))
            return True

    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    sink = HintSink()
    store.speculative_hints = sink
    source = fetchd_solana_preprocessed.SolanaPreprocessedSource(queue.Queue(), store, "wss://beta.example")
    store.register_source(source.name, source.source_spec)
    tx, mint = synthetic_create_tx()
    frame = b"\x01" + (11).to_bytes(8, "little") + b"f" * 64 + tx
    source.handle_frame(frame, 123)
    counters = store.snapshot()["counters"]
    assert counters["solana-preprocessed_frames"] == 1
    assert counters["solana-preprocessed_creates"] == 1
    assert sink.calls == [("ipfs://" + CID, fetchd.PUMP_GATEWAY, True, None)]


def test_preprocessed_error_redacts_endpoint_query_secret():
    text = fetchd_solana_preprocessed.redacted_exception(
        ValueError("bad wss://beta.example/?api-key=secret-value"),
        "wss://beta.example/?api-key=secret-value")
    assert "secret-value" not in text
    assert "<redacted>" in text or "<redacted-query>" in text
    text = fetchd_solana_preprocessed.redacted_exception(
        ValueError("bad api-key=abc%2Bxyz"),
        "wss://beta.example/?api-key=abc%2Bxyz")
    assert "abc%2Bxyz" not in text and "abc+xyz" not in text

def test_cid_from_ref():
    assert fetchd.cid_from_ref("ipfs://" + CID) == CID
    assert fetchd.cid_from_ref("https://ipfs.io/ipfs/" + CID + "?x=1") == CID
    assert fetchd.cid_from_ref(CID) == CID
    assert fetchd.cid_from_ref("https://cdn.example.com/a.png") == ""
    assert fetchd.cid_from_ref("") == ""
    assert fetchd.split_ipfs_ref("ipfs://" + CID + "/dir/icon.png?x=1") == (CID, "/dir/icon.png")


def test_looks_like_image():
    assert fetchd.MAX_IMAGE_BYTES == 8 * 1024 * 1024
    assert fetchd.looks_like_image(b"\xff\xd8\xff\xe0" + b"0" * (6 * 1024 * 1024))
    assert fetchd.looks_like_image(b"\xff\xd8\xff\xe0" + b"0" * 100)
    assert fetchd.looks_like_image(b"\x89PNG\r\n\x1a\n" + b"0" * 100)
    assert fetchd.looks_like_image(b"not really", "image/png")
    assert not fetchd.looks_like_image(b"not an image")
    assert not fetchd.looks_like_image(b"")


def test_flap_log_decode():
    token = "0x000000000000000000000000000000000000abcd"
    ev = {
        "transactionHash": "0xabc",
        "logIndex": "0x2",
        "data": flap_data(token=token),
    }
    cand = fetchd.flap_candidate_from_log(ev)
    assert cand is not None
    assert cand.chain == "bsc"
    assert cand.token.lower() == token
    assert cand.symbol == "SYM"
    assert cand.metadata_ref == "ipfs://" + CID
    assert cand.event_key == "0xabc:0x2"


def test_store_image_and_token_roundtrip(tmp_path):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    cand = fetchd.Candidate("test", "solana", "mint", "mint", "SYM", image_ref=CID)
    key = fetchd.image_key(CID)
    store.image_done(key, "ok", cid=CID, nbytes=123, source_url=CID)
    store.token_done(cand, key, "ok", cid=CID, source_url=CID)
    row = store.token_get("solana", "MINT")
    assert row["cid"] == CID
    assert row["status"] == "ok"
    assert store.image_row(key)[0] == "ok"
    assert store.recent_images(1)[0]["cid"] == CID


def test_candidate_dedupe(tmp_path):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    assert not store.candidate_seen("a:1")
    assert store.candidate_seen("a:1")


def test_processor_ipfs_pin_smoke(tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    body = b"\xff\xd8\xff\xe0" + b"x" * 100
    pins = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            return

        def do_GET(self):
            if self.path.startswith("/ipfs/"):
                self.send_response(200)
                self.send_header("content-type", "image/jpeg")
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self):
            if "block/stat" in self.path:
                self.send_response(500)
                self.end_headers()
            elif "pin/add" in self.path:
                pins.append(self.path)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"{}")
            else:
                self.send_response(404)
                self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        args = make_args(base)
        cand = fetchd.Candidate("test", "solana", "mint", "mint", "SYM",
                                image_ref="ipfs://" + CID)
        fetchd.Processor(args, store).process(cand)
        row = store.token_get("solana", "mint")
        assert row["status"] == "ok"
        assert row["cid"] == CID
        assert pins
    finally:
        server.shutdown()


def make_args(base, gateways=()):
    from types import SimpleNamespace
    return SimpleNamespace(ipfs_api=base, ipfs_gateway=base, race_timeout=2, meta_timeout=2,
                           fetch_timeout=2, ipfs_fallback_gateways=list(gateways), pin_wait=2,
                           pin_rescue_wait=0.2, retry_fast=[0.5, 1], retry_max=2, retry_delay=15)


def test_public_url_guard():
    assert fetchd.public_url_error("http://127.0.0.1:8080/x") == "non_public_ip"
    assert fetchd.public_url_error("http://localhost/x") == "non_public_ip"
    assert fetchd.public_url_error("file:///etc/passwd") == "bad_url"
    assert fetchd.http_get("http://127.0.0.1:9/", untrusted=True).error == "non_public_ip"


def test_fetch_ipfs_accepts_mixed_candidate_shapes(tmp_path, monkeypatch):
    from types import SimpleNamespace

    def fake_http_get(url, timeout=1, max_bytes=1024, untrusted=False):
        return fetchd.FetchResult(0, b"", 1, "offline")

    monkeypatch.setattr(fetchd_transport, "http_get", fake_http_get)
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = SimpleNamespace(ipfs_api="", ipfs_gateway="http://node", race_timeout=0.01,
                           fetch_timeout=1, ipfs_fallback_gateways=["http://fallback"])
    proc = fetchd.Processor(args, store)
    result = proc.fetch_ipfs(CID, "https://ipfs.io/ipfs/" + CID, "https://upstream")
    assert result.status == 0
    assert result.error == "offline"


def raw_cid(data):
    import base64
    import hashlib
    raw = b"\x01\x55\x12\x20" + hashlib.sha256(data).digest()
    return "b" + base64.b32encode(raw).decode().lower().rstrip("=")


def car_bytes(blocks):
    def varint(n):
        out = bytearray()
        while True:
            b = n & 0x7F
            n >>= 7
            out.append(b | (0x80 if n else 0))
            if not n:
                return bytes(out)
    header = b"\xa2eroots\x80gversion\x01"
    body = varint(len(header)) + header
    for cid_bin, data in blocks:
        body += varint(len(cid_bin) + len(data)) + cid_bin + data
    return body


def test_decode_cid_kinds():
    assert fetchd.decode_cid("bafkreiafbz2mckys6fnnllcj3bepycoyevx62dngkw5yf7akmli4tsdekq")[0] == fetchd.CODEC_RAW
    assert fetchd.decode_cid("bafybeihjxsrmacxcdfwrpqhkwsyb5dp3qp3tmrw24ao3673fo3o4vmvwbq")[0] == fetchd.CODEC_DAG_PB
    assert fetchd.decode_cid("QmPyiCR3tqeWxco6Ks6yHVWwgFtVXtBePnvqt2hiSpbVWB")[0] == fetchd.CODEC_DAG_PB
    assert fetchd.decode_cid("not-a-cid") is None
    data = b"hello ipfs"
    parsed = fetchd.decode_cid(raw_cid(data))
    assert fetchd.verify_block(parsed, data)
    assert not fetchd.verify_block(parsed, data + b"!")




def pb_varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def pb_bytes_field(field, value):
    return pb_varint(field << 3 | 2) + pb_varint(len(value)) + value


def dag_pb_node(link_cids):
    links = b"".join(pb_bytes_field(2, pb_bytes_field(1, cid_bin)) for cid_bin in link_cids)
    return pb_bytes_field(1, b"\x08\x01") + links


def cid_bin(codec, data):
    import hashlib
    return b"\x01" + bytes([codec]) + b"\x12\x20" + hashlib.sha256(data).digest()


def test_verify_car():
    import hashlib
    data = b"\x89PNG\r\n\x1a\n" + b"p" * 50
    cid_bin = b"\x01\x55\x12\x20" + hashlib.sha256(data).digest()
    want = fetchd.decode_cid(raw_cid(data))
    assert fetchd.verify_car(car_bytes([(cid_bin, data)]), want) == ""
    assert fetchd.verify_car(car_bytes([(cid_bin, data + b"x")]), want) == "car_bad_block"
    other = b"other"
    other_bin = b"\x01\x55\x12\x20" + hashlib.sha256(other).digest()
    assert fetchd.verify_car(car_bytes([(other_bin, other)]), want) == "car_missing_root"
    assert fetchd.verify_car(b"\x05ab", want).startswith("car_")


def test_verify_car_requires_linked_blocks():
    leaf = b"leaf"
    leaf_bin = cid_bin(fetchd.CODEC_RAW, leaf)
    root = dag_pb_node([leaf_bin])
    root_bin = cid_bin(fetchd.CODEC_DAG_PB, root)
    want = fetchd.parse_cid_bytes(root_bin)[0]
    assert fetchd.verify_car(car_bytes([(root_bin, root)]), want) == "car_missing_link"
    assert fetchd.verify_car(car_bytes([(root_bin, root), (leaf_bin, leaf)]), want) == ""

    inline = b"x"
    inline_bin = b"\x01\x55\x00" + bytes([len(inline)]) + inline
    inline_root = dag_pb_node([inline_bin])
    inline_root_bin = cid_bin(fetchd.CODEC_DAG_PB, inline_root)
    inline_want = fetchd.parse_cid_bytes(inline_root_bin)[0]
    assert fetchd.verify_car(car_bytes([(inline_root_bin, inline_root)]), inline_want) == ""


def test_shrine_candidate():
    ev = {"type": "new_launch", "protocol": "FLAP", "token": "0xE1537D755e24f4f8C5e055ED26Cd4593a4E1bF88",
          "symbol": "SBAK", "txHash": "0xf818", "timestamp": 1796972618,
          "meta": "bafkreiaewmxkwvkab7ef6fmmojianmz4yawo6sip33bnnl7y2wtk2fclp4"}
    cand = fetchd.shrine_candidate(ev)
    assert cand.chain == "bsc" and cand.token == ev["token"].lower()
    assert cand.metadata_ref == ev["meta"] and cand.upstream_gateway == fetchd.FLAP_GATEWAY
    assert cand.event_ts == 1796972618
    assert fetchd.shrine_candidate({**ev, "meta": "https://example.com/m.json", "metaUri": ""}) is None
    assert fetchd.shrine_candidate({**ev, "type": "graduated"}) is None


def test_intake_signal_contract(tmp_path):
    from dataclasses import replace
    import queue
    import pytest
    sig = fetchd.Signal("test", "bsc", "0xabc", "0xabc", "S", metadata_ref=CID)
    assert sig.kind == fetchd.KIND_TOKEN_EVENT
    assert sig.trust == fetchd.TRUST_CONFIRMED
    assert not hasattr(sig, "attempt")
    admitted = fetchd.candidate_from_signal(sig)
    assert isinstance(admitted, fetchd.Candidate)
    assert admitted.attempt == 0 and admitted.queued_ns == 0

    hint = fetchd.shrine_candidate({"type": "new_launch", "token": "0xabc", "image": "ipfs://" + CID},
                                   allow_hint=True)
    assert hint.kind == fetchd.KIND_IMAGE
    assert hint.trust == fetchd.TRUST_HINT

    with pytest.raises(ValueError):
        fetchd.validate_signal(replace(sig, kind="bad"))
    with pytest.raises(ValueError):
        fetchd.validate_signal(replace(sig, trust="bad"))

    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    q = queue.Queue()
    assert store.admit(q, sig)
    assert type(q.get_nowait()) is fetchd.Candidate
    with pytest.raises(ValueError):
        store.admit(queue.Queue(), replace(sig, kind="bad"))


class HintSink:
    def __init__(self):
        self.calls = []

    def offer(self, ref, meta=True):
        self.calls.append((ref, meta))
        return True


def test_admission_routes_metadata_prewarmers(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    hints = HintSink()
    store.register_metadata_prewarmer("solana", hints)
    sig = fetchd.Signal("test", "solana", "mint", "mint", "S", metadata_ref="ipfs://" + CID)
    result = store.admission(queue.Queue(), sig)
    assert result.accepted and result.metadata_hint_offered
    assert hints.calls == [("ipfs://" + CID, True)]


def test_bsc_metadata_hint_waits_for_token_ownership(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    hints = HintSink()
    store.register_metadata_prewarmer("bsc", hints)
    q = queue.Queue()
    first = fetchd.Signal("one", "bsc", "0xabc", "0xabc", "S", metadata_ref=CID, event_key="one")
    dup = fetchd.Signal("two", "bsc", "0xabc", "0xabc", "S", metadata_ref=CID, event_key="two")
    assert store.admission(q, first).metadata_hint_offered
    assert len(hints.calls) == 1
    result = store.admission(q, dup)
    assert not result.accepted and not result.metadata_hint_offered
    assert len(hints.calls) == 1


def test_unconfirmed_signal_does_not_enter_token_admission(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = HintSink()
    sig = fetchd.Signal("test", "bsc", "0xabc", "0xabc", "", image_ref="ipfs://" + CID,
                        kind=fetchd.KIND_IMAGE, trust=fetchd.TRUST_HINT)
    q = queue.Queue()
    result = store.admission(q, sig)
    assert not result.accepted and result.reason == "unbound_hint"
    assert result.image_hint_offered
    assert q.empty()
    assert store.speculative_hints.calls == [("ipfs://" + CID, False)]
    assert "bsc_candidates" not in store.snapshot()["counters"]


def test_unbound_cid_signal_prewarms_without_token(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = HintSink()
    sig = fetchd.Signal("ipni", kind=fetchd.KIND_UNKNOWN, trust=fetchd.TRUST_SPECULATIVE, cid=CID)
    q = queue.Queue()
    result = store.admission(q, sig)
    assert not result.accepted and result.reason == "unbound_speculative"
    assert result.image_hint_offered
    assert not result.metadata_hint_offered
    assert q.empty()
    assert store.speculative_hints.calls == [(CID, False)]
    assert "unknown_candidates" not in store.snapshot()["counters"]

    meta = fetchd.Signal("ipni", kind=fetchd.KIND_METADATA, trust=fetchd.TRUST_SPECULATIVE, cid=CID)
    result = store.admission(queue.Queue(), meta)
    assert result.metadata_hint_offered
    assert store.speculative_hints.calls == [(CID, False), (CID, True)]



def test_unbound_intake_dedupes_repeated_content(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = HintSink()
    sig = fetchd.Signal("ipni", kind=fetchd.KIND_UNKNOWN, trust=fetchd.TRUST_SPECULATIVE, cid=CID)
    first = store.admission(queue.Queue(), sig)
    duplicate = store.admission(queue.Queue(), sig)
    assert first.image_hint_offered
    assert duplicate.reason == "unbound_duplicate"
    assert not duplicate.image_hint_offered
    assert store.speculative_hints.calls == [(CID, False)]
    intake = store.snapshot()["intake"]
    assert intake["unbound_duplicate"] == 1 and intake["unbound_refs_admitted"] == 1


def test_unbound_intake_rate_limit_is_per_source_and_trust(tmp_path, monkeypatch):
    import queue
    monkeypatch.setenv("INTAKE_UNBOUND_RATE_PER_SEC", "1")
    monkeypatch.setenv("INTAKE_UNBOUND_BURST", "1")
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = HintSink()
    cid2 = CID[:-1] + "5"
    one = fetchd.Signal("ipni", kind=fetchd.KIND_UNKNOWN, trust=fetchd.TRUST_SPECULATIVE, cid=CID)
    two = fetchd.Signal("ipni", kind=fetchd.KIND_UNKNOWN, trust=fetchd.TRUST_SPECULATIVE, cid=cid2)
    other = fetchd.Signal("want-have", kind=fetchd.KIND_UNKNOWN, trust=fetchd.TRUST_SPECULATIVE, cid=cid2)
    assert store.admission(queue.Queue(), one).reason == "unbound_speculative"
    limited = store.admission(queue.Queue(), two)
    assert limited.reason == "unbound_rate_limited"
    assert not limited.image_hint_offered
    assert store.snapshot()["intake"]["unbound_dedupe_entries"] == 1
    assert store.admission(queue.Queue(), other).reason == "unbound_speculative"
    intake = store.snapshot()["intake"]
    assert intake["unbound_rate_limited"] == 1
    assert intake["unbound_rate_limited_ipni:speculative"] == 1


def test_unbound_ipni_default_contracted_without_explicit_global_rate(tmp_path, monkeypatch):
    import queue
    monkeypatch.delenv("INTAKE_UNBOUND_RATE_PER_SEC", raising=False)
    monkeypatch.delenv("INTAKE_UNBOUND_SOURCE_RATES", raising=False)
    monkeypatch.setenv("INTAKE_UNBOUND_BURST", "1")
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = HintSink()
    assert store.unbound_source_rates.get("ipni:speculative") == 0.5
    cid2 = CID[:-1] + "5"
    one = fetchd.Signal("ipni", kind=fetchd.KIND_UNKNOWN, trust=fetchd.TRUST_SPECULATIVE, cid=CID)
    two = fetchd.Signal("ipni", kind=fetchd.KIND_UNKNOWN, trust=fetchd.TRUST_SPECULATIVE, cid=cid2)
    assert store.admission(queue.Queue(), one).reason == "unbound_speculative"
    # Burst 1 admits the first; refilling at 0.5/s cannot serve a second immediately.
    assert store.admission(queue.Queue(), two).reason == "unbound_rate_limited"


def test_unbound_explicit_global_rate_overrides_builtin_contraction(tmp_path, monkeypatch):
    import queue
    monkeypatch.setenv("INTAKE_UNBOUND_RATE_PER_SEC", "100")
    monkeypatch.delenv("INTAKE_UNBOUND_SOURCE_RATES", raising=False)
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    assert "ipni:speculative" not in store.unbound_source_rates


def test_unbound_source_rates_override_and_zero_disable(tmp_path, monkeypatch):
    import queue
    monkeypatch.delenv("INTAKE_UNBOUND_RATE_PER_SEC", raising=False)
    monkeypatch.setenv("INTAKE_UNBOUND_SOURCE_RATES", "ipni:speculative=0,want-have:speculative=50")
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = HintSink()
    assert store.unbound_source_rates["ipni:speculative"] == 0
    assert store.unbound_source_rates["want-have:speculative"] == 50
    one = fetchd.Signal("ipni", kind=fetchd.KIND_UNKNOWN, trust=fetchd.TRUST_SPECULATIVE, cid=CID)
    assert store.admission(queue.Queue(), one).reason == "unbound_rate_limited"
    assert not store.admission(queue.Queue(), one).image_hint_offered


def intake_row(rows, **want):
    for row in rows:
        if all(row.get(key) == value for key, value in want.items()):
            return row
    return None


def test_intake_observability_tracks_unbound_coverage_and_lag(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    first = fetchd.Signal("newblock", chain="bsc", kind=fetchd.KIND_IMAGE,
                          trust=fetchd.TRUST_SPECULATIVE, cid=CID, received_ns=1_000_000_000)
    duplicate = fetchd.Signal("ipni", chain="ipni", kind=fetchd.KIND_IMAGE,
                              trust=fetchd.TRUST_SPECULATIVE, cid=CID, received_ns=1_050_000_000)
    assert store.admission(queue.Queue(), first).reason == "unbound_speculative"
    assert store.admission(queue.Queue(), duplicate).reason == "unbound_duplicate"
    intake = store.snapshot()["intake"]
    assert intake_row(intake["result_stats"], source="newblock", reason="unbound_speculative")["count"] == 1
    assert intake_row(intake["result_stats"], source="ipni", reason="unbound_duplicate")["count"] == 1
    lag = intake_row(intake["lag_stats"], source="ipni", basis="image")
    assert lag["count"] == 1 and lag["total_ms"] == 50
    text = fetchd.render_fetchd_prometheus(store.snapshot())
    assert 'reason="unbound_duplicate"} 1' in text
    assert 'basis="image"} 50' in text


def test_intake_observability_marks_unactionable_unbound_signal(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    sig = fetchd.Signal("newblock", chain="bsc", kind=fetchd.KIND_UNKNOWN,
                        trust=fetchd.TRUST_SPECULATIVE, key="0xabc")
    result = store.admission(queue.Queue(), sig)
    assert result.reason == "unbound_no_ref"
    row = intake_row(store.snapshot()["intake"]["result_stats"], source="newblock", reason="unbound_no_ref")
    assert row["count"] == 1


def test_intake_observability_tracks_confirmed_source_race(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    q = queue.Queue()
    first = fetchd.Signal("one", "bsc", "0xabc", "0xabc", "S", event_key="tx1", received_ns=1_000_000_000)
    duplicate = fetchd.Signal("two", "bsc", "0xabc", "0xabc", "S", event_key="tx2", received_ns=1_030_000_000)
    assert store.admission(q, first).reason == "first"
    assert store.admission(q, duplicate).reason == "duplicate_token"
    intake = store.snapshot()["intake"]
    assert intake_row(intake["result_stats"], source="one", reason="first")["count"] == 1
    assert intake_row(intake["result_stats"], source="two", reason="duplicate_token")["count"] == 1
    lag = intake_row(intake["lag_stats"], source="two", basis="token")
    assert lag["count"] == 1 and lag["total_ms"] == 30


def test_want_signal_source_admits_exact_cid_hint(tmp_path):
    import queue

    class UnknownSink:
        def __init__(self):
            self.calls = []

        def offer_with_upstream(self, ref, upstream="", meta=True, kind=None):
            self.calls.append((ref, upstream, meta, kind))
            return True

    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = UnknownSink()
    src = fetchd.WantSignalSource(queue.Queue(), store, "engine.sock")
    peer = "12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ"
    row = {"peer": peer, "cid": CID, "want_type": "Have", "observed_ms": fetchd.now_ms() - 25}
    before = fetchd.time.monotonic_ns()
    sig = src.signal(row)
    after = fetchd.time.monotonic_ns()
    assert before - 100_000_000 <= sig.received_ns <= after - 10_000_000
    assert sig.chain == "bitswap" and sig.kind == fetchd.KIND_UNKNOWN and sig.trust == fetchd.TRUST_HINT
    assert sig.source == "want-" + peer and sig.cid == CID
    result = src.handle_row(row)
    assert result.reason == "unbound_hint" and result.image_hint_offered
    assert store.speculative_hints.calls == [(CID, "", False, "unknown")]
    intake = store.snapshot()["intake"]
    assert intake_row(intake["result_stats"], source="want-" + peer, reason="unbound_hint")["count"] == 1


def test_want_signal_source_rejects_bad_rows(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    src = fetchd.WantSignalSource(queue.Queue(), store, "engine.sock")
    assert src.signal({"peer": "", "cid": CID}) is None
    assert src.signal({"peer": "peer", "cid": "not-a-cid"}) is None
    assert src.handle_row({"peer": "peer", "cid": "not-a-cid"}) is None
    assert store.snapshot()["counters"]["want-have_bad_signal"] == 1


def test_want_signal_source_polls_private_engine(tmp_path, monkeypatch):
    import queue
    import fetchd_ingest
    peer = "12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ"
    calls = []

    def fake_unix_post(path, target, data, headers, timeout, limit, method="POST"):
        calls.append((path, target, timeout, limit, method))
        return json.dumps({"enabled": True, "dropped": 0, "signals": [
            {"peer": peer, "cid": CID, "want_type": "Have", "observed_ms": fetchd.now_ms()}
        ]}).encode()

    monkeypatch.setattr(fetchd_ingest, "unix_post", fake_unix_post)
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = HintSink()
    src = fetchd.WantSignalSource(queue.Queue(), store, "engine.sock", wait_ms=500, limit=128)
    assert src.poll_once() == 1
    assert calls == [("engine.sock", "/v1/want-signals?wait_ms=500&limit=128", 2.0, 65536, "GET")]
    assert store.speculative_hints.calls == [(CID, False)]
    assert store.snapshot()["counters"]["want-have_connected"] == 1

def test_declared_source_spec_describes_signal_shape():
    src = fetchd.PumpPortalWSSource(None, None, "wss://user:secret@example.com/ws", name="pumpdev")
    row = fetchd.describe_source(src)
    assert row["chain"] == "solana" and row["kind"] == "websocket"
    assert row["signals"] == ["token_event/confirmed"]
    assert row["binds_tokens"] is True
    assert row["endpoint"] == "wss://example.com"
    assert "secret" not in json.dumps(row)


def test_register_sources_registers_declared_signal_aliases(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    src = fetchd.BscFlapWSSource(None, store, "wss://example.com")
    fetchd.register_sources([src])
    assert store.source_specs["bsc-flap-ws"] is src.source_spec
    assert store.source_specs["bsc-flap"] is src.source_spec

    good = fetchd.Signal("bsc-flap", "bsc", "0xabc", "0xabc", metadata_ref="ipfs://" + CID)
    q = queue.Queue()
    assert store.admission(q, good).accepted

    bad = fetchd.Signal("bsc-flap", "bsc", "0xabc", "0xabc", kind=fetchd.KIND_IMAGE,
                        trust=fetchd.TRUST_HINT, image_ref="ipfs://" + CID)
    rejected = store.admission(None, bad)
    assert rejected.reason == "undeclared_source_shape"
    assert store.snapshot()["intake"]["source_shape_rejected"] == 1


def test_newblock_stream_signal_matches_unified_contract(tmp_path):
    import queue
    row = {
        "type": "signal", "source": "newblock", "chain": "bsc", "platform": "flap",
        "kind": fetchd.KIND_METADATA, "trust": fetchd.TRUST_SPECULATIVE,
        "cid": CID, "metadata_ref": CID, "upstream_gateway": fetchd.FLAP_GATEWAY,
        "key": "0xabc", "event_key": "0xabc", "tx_hash": "0xabc",
        "event_ts": 1798100000, "seen_ms": 1798100000123,
    }
    sig = fetchd.stream_signal(row)
    assert sig is not None
    assert sig.source == "newblock" and sig.chain == "bsc" and sig.cid == CID
    assert sig.key == sig.event_key == "0xabc" and sig.seen_ms == 1798100000123
    assert sig.kind == fetchd.KIND_METADATA and sig.trust == fetchd.TRUST_SPECULATIVE

    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    store.speculative_hints = HintSink()
    result = store.admission(queue.Queue(), sig)
    assert not result.accepted and result.reason == "unbound_speculative"
    assert result.metadata_hint_offered
    assert store.speculative_hints.calls == [(CID, True)]


def test_unbound_upstream_hint_reaches_speculative_sink(tmp_path):
    import queue

    class UpstreamSink:
        def __init__(self):
            self.calls = []

        def offer_with_upstream(self, ref, upstream="", meta=True):
            self.calls.append((ref, upstream, meta))
            return True

    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    sink = UpstreamSink()
    store.speculative_hints = sink
    sig = fetchd.Signal("newblock", "bsc", "0xabc", "0xabc", kind=fetchd.KIND_METADATA,
                        trust=fetchd.TRUST_SPECULATIVE, cid=CID,
                        upstream_gateway=fetchd.FLAP_GATEWAY)
    result = store.admission(queue.Queue(), sig)
    assert result.metadata_hint_offered
    assert sink.calls == [(CID, fetchd.FLAP_GATEWAY, True)]


def test_upload_hint_stream_defaults_source_without_changing_newblock():
    row = {"type": "signal", "chain": "solana", "kind": fetchd.KIND_METADATA,
           "trust": fetchd.TRUST_SPECULATIVE, "cid": CID, "key": "upload-1"}
    assert fetchd.stream_signal(dict(row)).source == "newblock"
    assert fetchd.stream_signal(dict(row), default_source="upload-hint").source == "upload-hint"
    src = fetchd.SignalStreamSource(None, None, "http://127.0.0.1:16062/events",
                                    name="upload-hint", chain="solana", default_source="upload-hint",
                                    kinds=(fetchd.KIND_METADATA, fetchd.KIND_IMAGE), fixed_source=True)
    assert src.signal_sources == ("upload-hint",)
    assert fetchd.describe_source(src)["chain"] == "solana"
    assert (fetchd.KIND_UNKNOWN, fetchd.TRUST_SPECULATIVE) not in src.source_spec.signals
    assert (fetchd.KIND_TOKEN_EVENT, fetchd.TRUST_HINT) not in src.source_spec.signals
    fixed = dict(row, source="producer-controlled")
    assert src.parse_signal(fixed).source == "upload-hint"
    ref_only = {"type": "signal", "kind": fetchd.KIND_METADATA, "trust": fetchd.TRUST_SPECULATIVE,
                "metadata_ref": "ipfs://" + CID}
    assert fetchd.stream_signal(ref_only).key == CID


def test_newblock_stream_input_validation():
    row = {"type": "signal", "chain": "bsc", "kind": fetchd.KIND_METADATA,
           "trust": fetchd.TRUST_SPECULATIVE, "cid": CID, "key": "0xabc"}
    assert fetchd.stream_signal({**row, "trust": "confirmed"}) is None
    assert fetchd.stream_signal({**row, "trust": "bad"}) is None
    assert fetchd.stream_signal({**row, "cid": "not-a-cid"}) is None
    assert fetchd.stream_signal({**row, "type": "hello"}) is None
    with pytest.raises(ValueError):
        fetchd.SignalStreamSource(None, None, "http://192.0.2.1:16061/events")
    src = fetchd.SignalStreamSource(None, None, "http://127.0.0.1:16061/events")
    assert src.endpoint.endswith("/events")
    row = fetchd.describe_source(src)
    assert row["chain"] == "bsc" and row["kind"] == "ndjson_stream"
    assert row["binds_tokens"] is False
    assert "metadata/speculative" in row["signals"]


def test_newblock_stream_source_registration_covers_wire_source(tmp_path):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    src = fetchd.SignalStreamSource(None, store, "http://127.0.0.1:16061/events")
    fetchd.register_sources([src])
    assert store.source_specs["bsc-newblock"] is src.source_spec
    assert store.source_specs["newblock"] is src.source_spec


def test_signal_stream_source_consumes_chunked_ndjson(tmp_path):
    import http.server
    import queue
    import threading
    row = json.dumps({"type": "signal", "source": "newblock", "chain": "bsc",
                      "kind": fetchd.KIND_METADATA, "trust": fetchd.TRUST_SPECULATIVE,
                      "cid": CID, "metadata_ref": CID, "key": "0xabc", "seen_ms": 1}).encode() + b"\n"

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for line in [b'{"type":"hello"}\n', row]:
                self.wfile.write(b"%x\r\n" % len(line) + line + b"\r\n")
                self.wfile.flush()
            self.wfile.write(b"0\r\n\r\n")

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        store.speculative_hints = HintSink()
        src = fetchd.SignalStreamSource(queue.Queue(), store,
                                        f"http://127.0.0.1:{server.server_port}/events")
        with pytest.raises(EOFError):
            src.listen()
        assert store.speculative_hints.calls == [(CID, True)]
        assert store.snapshot()["counters"]["bsc-newblock_connected"] == 1
    finally:
        server.shutdown()
        server.server_close()


def test_upload_hint_stream_prewarms_metadata_and_image_without_binding(tmp_path):
    import http.server
    import queue
    import threading
    ref = "ipfs://" + CID
    row = json.dumps({"type": "signal", "chain": "solana", "kind": fetchd.KIND_METADATA,
                      "trust": fetchd.TRUST_SPECULATIVE, "cid": CID, "metadata_ref": ref,
                      "image_ref": ref, "key": "upload-1", "seen_ms": 1}).encode() + b"\n"

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self.wfile.write(b"%x\r\n" % len(row) + row + b"\r\n0\r\n\r\n")

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        store.speculative_hints = HintSink()
        src = fetchd.SignalStreamSource(queue.Queue(), store,
                                        f"http://127.0.0.1:{server.server_port}/events",
                                        name="upload-hint", chain="solana", default_source="upload-hint")
        fetchd.register_sources([src])
        with pytest.raises(EOFError):
            src.listen()
        assert set(store.speculative_hints.calls) == {(ref, False), (ref, True)}
        assert not store.snapshot()["candidates"]
    finally:
        server.shutdown()
        server.server_close()


def test_speculative_upstream_hint_reaches_engine_task():
    import threading
    done = threading.Event()
    calls = []

    def send(path, api, cid, limit, timeout, **kwargs):
        calls.append((cid, limit, kwargs))
        done.set()
        return fetchd.FetchResult(200, b"", 1, winner="direct", via="direct")

    hints = fetchd.EarlyRoots("socket", "api", send=send, source="platform")
    assert hints.offer_with_upstream(CID, fetchd.FLAP_GATEWAY, meta=True)
    assert done.wait(1)
    assert calls[0][2]["upstream"] == fetchd.FLAP_GATEWAY
    assert calls[0][2]["source"] == "platform"
    assert "kind" not in calls[0][2]

    done.clear()
    assert hints.offer_with_upstream(CID, meta=False, kind="unknown")
    assert done.wait(1)
    assert calls[-1][2]["kind"] == "unknown"



def test_early_metadata_hint_parses_image_and_recursively_prewarms(tmp_path, monkeypatch):
    import threading
    image_cid = "bafkreiafbz2mckys6fnnllcj3bepycoyevx62dngkw5yf7akmli4tsdekq"
    calls = []
    done = threading.Event()

    def send(path, api, cid, limit, timeout, **kwargs):
        calls.append((cid, limit, kwargs))
        if len(calls) >= 2:
            done.set()
        return fetchd.FetchResult(200, b"", 1, winner="direct", via="direct")

    body = json.dumps({"image": "ipfs://" + image_cid}).encode()
    monkeypatch.setattr(fetchd_processor, "ipfs_cat", lambda *args, **kwargs: body)
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    hints = fetchd.EarlyRoots("socket", "api", send=send, source="solana", store=store)
    assert hints.offer_with_upstream("ipfs://" + CID, fetchd.PUMP_GATEWAY, meta=True)
    assert done.wait(1)
    assert calls[0][0] == CID and calls[0][1] == fetchd.MAX_META_BYTES
    assert calls[1][0] == image_cid and calls[1][1] == fetchd.MAX_IMAGE_BYTES
    assert calls[1][2]["upstream"] == fetchd.PUMP_GATEWAY
    assert store.metadata_image(fetchd.cid_identity_key(CID)) == "ipfs://" + image_cid
    assert store.snapshot()["counters"]["early_metadata_image_ok"] == 1

def test_solana_ws_sources_accepts_comma_separated_endpoints():
    from types import SimpleNamespace
    args = SimpleNamespace(pumpportal_ws="wss://one.example,wss://two.example,,",
                           solana_wss="wss://sol-one.example",
                           accelerator_socket="", ipfs_api="", early_ws_roots=False)
    sources = fetchd.solana_ws_sources(args, None, None)
    assert [x.name for x in sources] == ["pumpportal-ws", "pumpportal-ws-2", "solana-logs-ws"]
    assert [x.wss_url for x in sources] == ["wss://one.example", "wss://two.example", "wss://sol-one.example"]

    args.solana_wss = "wss://mainnet.helius-rpc.com/?api-key=test,wss://sol-one.example"
    sources = fetchd.solana_ws_sources(args, None, None)
    assert [x.name for x in sources[-2:]] == ["solana-helius-logs-ws", "solana-logs-ws"]
    assert fetchd.solana_ws_sources(SimpleNamespace(pumpportal_ws="", accelerator_socket="",
                                                    ipfs_api="", early_ws_roots=False), None, None) == []


def test_solana_logs_subscription_uses_create_mint_authority():
    params = fetchd.SolanaLogsWSSource.subscription_params()
    assert params[0]["mentions"] == [fetchd.PUMP_MINT_AUTHORITY]
    assert fetchd.PUMP_PROGRAM not in params[0]["mentions"]
    assert params[1]["commitment"] == "processed"


def test_solana_grpc_subscription_request_uses_create_account_filters():
    import geyser_pb2
    import fetchd_solana_grpc as grpc_source

    request = grpc_source.subscribe_request(geyser_pb2)
    filter_tx = request.transactions["pump_create_candidates"]
    assert filter_tx.vote is False
    assert filter_tx.failed is False
    assert list(filter_tx.account_include) == [fetchd.PUMP_PROGRAM]
    assert list(filter_tx.account_required) == [fetchd.PUMP_PROGRAM, fetchd.PUMP_MINT_AUTHORITY]
    assert request.commitment == geyser_pb2.CommitmentLevel.PROCESSED


def test_solana_grpc_extracts_create_v2_instruction():
    import geyser_pb2
    import solana_storage_pb2 as storage
    import fetchd_solana_grpc as grpc_source

    def anchor_string(value):
        raw = value.encode()
        return len(raw).to_bytes(4, "little") + raw

    keys = [bytes([i + 1]) * 32 for i in range(7)]
    pump_key = fetchd.b58decode(fetchd.PUMP_PROGRAM)
    data = (grpc_source.CREATE_V2_INSTRUCTION_DISCRIMINATOR + anchor_string("Name")
            + anchor_string("SYM") + anchor_string("ipfs://bafytest") + bytes([9]) * 32)
    ix = storage.CompiledInstruction(program_id_index=7, accounts=bytes([0, 1, 2, 3, 4, 5]), data=data)
    tx = storage.Transaction(signatures=[bytes([8]) * 64],
                             message=storage.Message(account_keys=keys, instructions=[ix]))
    info = geyser_pb2.SubscribeUpdateTransactionInfo(
        signature=bytes([7]) * 64, transaction=tx, meta=storage.TransactionStatusMeta(loaded_writable_addresses=[pump_key]), index=3)
    update = geyser_pb2.SubscribeUpdate(
        transaction=geyser_pb2.SubscribeUpdateTransaction(transaction=info, slot=11))

    rows = grpc_source.extract_creates(update)
    assert len(rows) == 1
    row = rows[0]
    assert row["instruction_variant"] == "create_v2"
    assert row["mint"] == fetchd.b58encode(keys[0])
    assert row["symbol"] == "SYM"
    assert row["uri"] == "ipfs://bafytest"
    assert "decode_error" not in row


def test_solana_grpc_sources_require_token_and_name_endpoints():
    from types import SimpleNamespace
    args = SimpleNamespace(solana_grpc="https://grpc-one.example,https://grpc-two.example",
                           solana_grpc_token="token")
    sources = fetchd.solana_grpc_sources(args, None, None)
    assert [x.name for x in sources] == ["solana-grpc", "solana-grpc-2"]
    assert [x.target for x in sources] == ["grpc-one.example:443", "grpc-two.example:443"]
    assert sources[0].source_spec.transport == "grpc"

    args.solana_grpc_token = ""
    try:
        fetchd.solana_grpc_sources(args, None, None)
    except ValueError as exc:
        assert "INTAKE_SOLANA_GRPC_TOKEN" in str(exc)
    else:
        raise AssertionError("missing token must fail fast")
    assert fetchd.solana_grpc_sources(SimpleNamespace(solana_grpc="", solana_grpc_token=""), None, None) == []


def test_solana_grpc_endpoint_validation():
    import fetchd_solana_grpc as grpc_source
    assert grpc_source.grpc_endpoint_target("laserstream-mainnet-tyo.helius-rpc.com") == \
        "laserstream-mainnet-tyo.helius-rpc.com:443"
    for bad in ("http://grpc.example", "https://user@grpc.example", "https://grpc.example/path",
                "https://grpc.example/?api-key=x"):
        try:
            grpc_source.grpc_endpoint_target(bad)
        except ValueError:
            pass
        else:
            raise AssertionError(bad)



def test_solana_preprocessed_sources_name_endpoints():
    from types import SimpleNamespace
    args = SimpleNamespace(solana_preprocessed_wss="wss://one.example,wss://two.example")
    sources = fetchd.solana_preprocessed_sources(args, None, None)
    assert [x.name for x in sources] == ["solana-preprocessed", "solana-preprocessed-2"]
    assert [x.wss_url for x in sources] == ["wss://one.example", "wss://two.example"]
    assert sources[0].source_spec.signals == ((fetchd.KIND_METADATA, fetchd.TRUST_SPECULATIVE),)
    assert fetchd.solana_preprocessed_sources(SimpleNamespace(solana_preprocessed_wss=""), None, None) == []


def test_preprocessed_only_keeps_solana_chord_fallback(tmp_path, monkeypatch):
    monkeypatch.setattr(fetchd_control, "wait_ipfs", lambda *args, **kwargs: None)
    class StopMain(Exception):
        pass

    seen = []

    def startup(sources):
        seen.extend(sources)
        raise StopMain()

    argv = ["--state", str(tmp_path / "state.sqlite"), "--workers", "0",
            "--no-enable-bsc", "--no-enable-robinhood",
            "--solana-preprocessed-wss", "wss://beta.example"]
    with pytest.raises(StopMain):
        fetchd.main(argv=argv, startup_func=startup, processor_cls=object)
    assert any(isinstance(src, fetchd.SolanaChordSource) for src in seen)
    assert any(isinstance(src, fetchd_solana_preprocessed.SolanaPreprocessedSource) for src in seen)

def test_solana_ws_sources_registers_metadata_prewarmers(tmp_path):
    from types import SimpleNamespace
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = SimpleNamespace(pumpportal_ws="wss://one.example", solana_wss="",
                           accelerator_socket="sock", ipfs_api="api", early_ws_roots=True)
    sources = fetchd.solana_ws_sources(args, None, store)
    assert sources and "solana" in store.metadata_prewarmers


def test_solana_ws_sources_accepts_explicit_source_class():
    from types import SimpleNamespace

    class FieldLikeSource(fetchd.PumpPortalWSSource):
        default_source_name = "pumpdev"

    class FieldLogsSource(fetchd.SolanaLogsWSSource):
        pass

    args = SimpleNamespace(pumpportal_ws="wss://one.example,wss://two.example",
                           solana_wss="wss://sol-one.example",
                           accelerator_socket="", ipfs_api="", early_ws_roots=False)
    sources = fetchd.solana_ws_sources(args, None, None, source_cls=FieldLikeSource,
                                       logs_source_cls=FieldLogsSource)
    assert [type(x) for x in sources] == [FieldLikeSource, FieldLikeSource, FieldLogsSource]
    assert [x.name for x in sources] == ["pumpdev", "pumpdev-2", "solana-logs-ws"]


def test_cross_source_token_dedupe(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    q = queue.Queue()
    a = fetchd.Candidate("shrine-bnb", "bsc", "0xabc", "0xABC", "S", metadata_ref=CID, event_key="tx1")
    b = fetchd.Candidate("bsc-flap", "bsc", "0xabc", "0xabc", "S", metadata_ref=CID, event_key="tx1:0x1")
    assert fetchd.emit_candidate(q, store, "shrine-bnb", a)
    assert not fetchd.emit_candidate(q, store, "bsc-flap", b)
    assert q.qsize() == 1 and q.get().seen_ms > 0
    counters = store.snapshot()["counters"]
    assert counters["token_first_shrine-bnb"] == 1 and counters["token_dup_bsc-flap"] == 1
    race = fetchd.source_race(counters)
    assert race["shrine-bnb"]["first"] == 1 and race["bsc-flap"]["dup"] == 1
    # 首个来源失败后，后到来源可以接手
    store.token_done(a, "meta:0xabc", "failed")
    c = fetchd.Candidate("bsc-flap", "bsc", "0xabc", "0xabc", "S", metadata_ref=CID, event_key="tx1:0x2")
    assert fetchd.emit_candidate(q, store, "bsc-flap", c)


def test_render_fetchd_prometheus():
    text = fetchd.render_fetchd_prometheus({
        "counters": {
            "candidates_seen": 7,
            "feed_events_solana_pumpdev": 5,
            "feed_events_bsc_bsc-flap": 3,
            "feed_connections_bsc_bsc-flap-ws": 2,
            "preheat_solana_pumpdev_ok": 4,
            "preheat_solana_pumpdev_failed": 1,
            "pin_background": 3,
            "pin_background_refresh": 2,
            "pin_background_failed": 1,
        },
        "images": {"ok": 2},
        "candidates": 6,
        "metadata_cache": 8,
        "intake": {"unbound_refs_admitted": 9, "unbound_duplicate": 2,
                   "unbound_rate_limited": 1, "source_shape_rejected": 3, "unbound_dedupe_entries": 4,
                   "result_stats": [dict(chain="bsc", source="newblock", kind="metadata", trust="speculative",
                                         reason="unbound_speculative", count=5),
                                    dict(chain="ipni", source="ipni", kind="image", trust="speculative",
                                         reason="unbound_rate_limited", count=1)],
                   "lag_stats": [dict(chain="bsc", source="newblock", kind="metadata", trust="speculative",
                                      basis="metadata", total_ms=120, count=3)]},
    })
    assert 'ipfs_fetchd_candidates_seen_total 7' in text
    assert 'ipfs_fetchd_feed_events_total{chain="solana",source="pumpdev"} 5' in text
    assert 'ipfs_fetchd_feed_events_total{chain="bsc",source="bsc-flap"} 3' in text
    assert 'ipfs_fetchd_feed_connections_total{chain="bsc",source="bsc-flap-ws"} 2' in text
    assert 'ipfs_fetchd_preheat_total{chain="solana",source="pumpdev",ok="true"} 4' in text
    assert 'ipfs_fetchd_preheat_total{chain="solana",source="pumpdev",ok="false"} 1' in text
    assert 'ipfs_fetchd_images{status="ok"} 2' in text
    assert 'ipfs_fetchd_metadata_cache_entries 8' in text
    assert 'ipfs_fetchd_pin_background_total 3' in text
    assert 'ipfs_fetchd_pin_background_refresh_total 2' in text
    assert 'ipfs_fetchd_pin_background_failed_total 1' in text
    assert 'ipfs_fetchd_intake_unbound_refs_admitted_total 9' in text
    assert 'ipfs_fetchd_intake_unbound_duplicate_total 2' in text
    assert 'ipfs_fetchd_intake_unbound_rate_limited_total 1' in text
    assert 'ipfs_fetchd_intake_source_shape_rejected_total 3' in text
    assert 'ipfs_fetchd_intake_unbound_dedupe_entries 4' in text
    assert 'ipfs_fetchd_intake_admissions_total{chain="bsc",source="newblock",kind="metadata",trust="speculative",reason="unbound_speculative"} 5' in text
    assert 'ipfs_fetchd_intake_admissions_total{chain="ipni",source="ipni",kind="image",trust="speculative",reason="unbound_rate_limited"} 1' in text
    assert 'ipfs_fetchd_intake_lag_ms_sum{chain="bsc",source="newblock",kind="metadata",trust="speculative",basis="metadata"} 120' in text
    assert 'ipfs_fetchd_intake_lag_ms_count{chain="bsc",source="newblock",kind="metadata",trust="speculative",basis="metadata"} 3' in text


def test_retry_delay_fast_then_slow():
    args = make_args("")
    assert [fetchd.retry_delay(args, n, True) for n in range(1, 6)] == [0.5, 1, 15, 30, None]
    assert [fetchd.retry_delay(args, n, False) for n in range(1, 4)] == [15, 30, None]


class FakeKubo:
    """假 kubo + 假上游 gateway：上游按 path 返回字节，kubo 记录 block/put 与 pin。"""

    def __init__(self, files, pin_ok=True):
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        self.files = files
        self.local = {}
        self.calls = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                return

            def reply(self, code, body=b"", ctype="application/octet-stream"):
                self.send_response(code)
                self.send_header("content-type", ctype)
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                path = self.path.split("?")[0]
                if path.startswith("/up/ipfs/"):
                    cid = path[len("/up/ipfs/"):]
                    if cid in fake.files:
                        return self.reply(200, fake.files[cid])
                    return self.reply(404)
                if path.startswith("/ipfs/") and path[6:] in fake.local:
                    return self.reply(200, fake.local[path[6:]])
                return self.reply(404)

            def do_POST(self):
                n = int(self.headers.get("content-length") or 0)
                body = self.rfile.read(n)
                fake.calls.append(self.path)
                if "block/stat" in self.path:
                    return self.reply(500)
                if "block/put" in self.path:
                    data = body.split(b"\r\n\r\n", 1)[1].rsplit(b"\r\n--", 1)[0]
                    cid = raw_cid(data)
                    fake.local[cid] = data
                    return self.reply(200, json.dumps({"Key": cid}).encode())
                if "pin/add" in self.path:
                    # Simulated pin cannot succeed before the block is present.
                    import time
                    from urllib.parse import parse_qs, urlsplit
                    key = parse_qs(urlsplit(self.path).query)["arg"][0]
                    until = time.monotonic()+1.5
                    while pin_ok and key not in fake.local and time.monotonic()<until:
                        time.sleep(.005)
                    return self.reply(200, b"{}") if pin_ok and key in fake.local else self.reply(500)
                return self.reply(404)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"


def test_metadata_then_image_raw_import(tmp_path):
    fetchd.PINS.clear()
    img = b"\x89PNG\r\n\x1a\n" + b"i" * 200
    img_cid = raw_cid(img)
    meta = json.dumps({"name": "X", "image": "ipfs://" + img_cid}).encode()
    meta_cid = raw_cid(meta)
    fake = FakeKubo({meta_cid: meta, img_cid: img})
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        args = make_args(fake.base, [fake.base + "/up"])
        cand = fetchd.Candidate("test", "bsc", "0xabc", "0xabc", "X", metadata_ref=meta_cid, seen_ms=fetchd.now_ms())
        proc = fetchd.Processor(args, store)
        assert proc.process(cand)
        row = store.token_get("bsc", "0xabc")
        assert row["cid"] == img_cid and row["meta_cid"] == meta_cid
        assert row["meta_status"] == "ok" and row["ready_ms"] is not None
        assert proc.t["meta_via"] == "raw" and proc.t["image_via"] == "raw"
        assert set(fake.local) == {meta_cid, img_cid}
        assert store.snapshot()["counters"]["ipfs_import_raw"] == 2
    finally:
        fake.server.shutdown()


def test_metadata_parse_cache_reuses_exact_cid(tmp_path, monkeypatch):
    img_cid = raw_cid(b"image")
    meta = json.dumps({"name": "X", "image": "ipfs://" + img_cid}).encode()
    meta_cid = raw_cid(meta)
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = make_args("")
    proc = fetchd.Processor(args, store)
    cand = fetchd.Candidate("test", "solana", "mint", "mint", "X", metadata_ref=meta_cid)
    calls = []

    def warm(*args, **kwargs):
        calls.append(args)
        return fetchd.Warm(True, via="raw", body=meta)

    monkeypatch.setattr(proc, "warm_cid", warm)
    assert proc.fetch_metadata(cand) == "ipfs://" + img_cid
    assert len(calls) == 1
    assert store.metadata_image(fetchd.cid_identity_key(meta_cid)) == "ipfs://" + img_cid
    assert proc.fetch_metadata(cand) == "ipfs://" + img_cid
    assert len(calls) == 1
    assert proc.t["meta_via"] == "parse_cache"
    counters = store.snapshot()["counters"]
    assert counters["metadata_parse_cache_store"] == 1
    assert counters["metadata_parse_cache_hit"] == 1


def test_metadata_parse_cache_lru_and_disable(tmp_path):
    store = fetchd.Store(str(tmp_path / "state.sqlite"), metadata_cache_entries=1)
    store.metadata_cached("a", "cid-a", "ipfs://a")
    store.metadata_cached("b", "cid-b", "ipfs://b")
    assert not store.metadata_image("a")
    assert store.metadata_image("b") == "ipfs://b"
    disabled = fetchd.Store(str(tmp_path / "disabled.sqlite"), metadata_cache_entries=0)
    disabled.metadata_cached("a", "cid-a", "ipfs://a")
    assert not disabled.metadata_image("a")


def test_cid_identity_key_keeps_codec():
    pb = "bafybei" + CID[7:]
    assert fetchd.cid_identity_key(CID).startswith("85:")
    assert fetchd.cid_identity_key(pb).startswith("112:")
    assert fetchd.cid_identity_key(CID).split(":", 1)[1] == fetchd.cid_identity_key(pb).split(":", 1)[1]
    assert fetchd.cid_identity_key(CID) != fetchd.cid_identity_key(pb)
    assert fetchd.cid_identity_key("not-a-cid") == ""


def test_tampered_bytes_not_imported(tmp_path):
    fetchd.PINS.clear()
    img = b"\x89PNG\r\n\x1a\n" + b"t" * 200
    img_cid = raw_cid(img)
    fake = FakeKubo({img_cid: img + b"tampered"}, pin_ok=False)
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        args = make_args(fake.base, [fake.base + "/up"])
        cand = fetchd.Candidate("test", "bsc", "0xabc", "0xabc", "X", image_ref=img_cid)
        proc = fetchd.Processor(args, store)
        assert not proc.process(cand)
        assert proc.t["retryable"] is True
        assert not fake.local
        assert store.token_get("bsc", "0xabc")["status"] == "failed"
    finally:
        fake.server.shutdown()


def test_accelerator_outage_falls_back(tmp_path):
    body = b"fallback"
    cid = raw_cid(body)
    fake = FakeKubo({cid: body})
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        args = make_args(fake.base, [fake.base+"/up"])
        args.accelerator_socket = str(tmp_path / "absent.sock")
        result = fetchd.Processor(args,store).warm_cid(cid,timeout=2)
        assert result.ok and fake.local[cid]==body
        assert store.snapshot()["counters"]["direct_miss"] == 1
    finally:
        fake.server.shutdown()


def test_direct_receipt_must_match(monkeypatch):
    import pytest
    monkeypatch.setattr(fetchd_transport,"unix_post",lambda *args:b'{"cid":"wrong","blocks":1}')
    with pytest.raises(ValueError):
        fetchd.direct_warm("test","test",CID,1024,1)


def test_direct_receipt_allows_65_blocks(monkeypatch):
    receipt = json.dumps(dict(cid=CID, blocks=65, root_peer="peer")).encode()
    monkeypatch.setattr(fetchd_transport, "unix_post", lambda *args: receipt)
    assert fetchd.direct_warm("test", "test", CID, 1024, 1).via == "direct"
    receipt = json.dumps(dict(cid=CID, blocks=66, root_peer="peer")).encode()
    monkeypatch.setattr(fetchd_transport, "unix_post", lambda *args: receipt)
    import pytest
    with pytest.raises(ValueError):
        fetchd.direct_warm("test", "test", CID, 1024, 1)


def test_direct_without_gateway():
    r=fetchd.race_verified([],timeout=1,direct=lambda:fetchd.FetchResult(200,b"",1,via="direct"))
    assert r.via=="direct"


def test_verified_import_returns_before_pin(tmp_path, monkeypatch):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    proc = fetchd.Processor(make_args(""), store)
    monkeypatch.setattr(fetchd_processor, "ipfs_present", lambda *_: False)
    monkeypatch.setattr(proc, "start_pin", lambda cid, force=False: (object(), {}))
    monkeypatch.setattr(proc, "trustless_candidates", lambda *args: [])
    monkeypatch.setattr(proc, "wait_pin", lambda *args: (_ for _ in ()).throw(AssertionError("wait_pin called")))
    monkeypatch.setattr(proc, "background_pin", lambda pin, cid: True)
    result = fetchd.FetchResult(200, b"image", 12, via="raw", winner="fallback-0")
    monkeypatch.setattr(fetchd_processor, "race_verified", lambda *args, **kwargs: result)
    warm = proc.warm_cid(CID, timeout=1)
    assert warm.ok and warm.pin_pending
    assert warm.pin_ms == 0


def test_background_pin_refreshes_without_blocking(tmp_path, monkeypatch):
    import time

    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    proc = fetchd.Processor(make_args(""), store)

    class PendingThread:
        def __init__(self, done=False):
            self.done = done

        def is_alive(self):
            return not self.done

        def join(self, timeout=None):
            return None

    pending = (PendingThread(), {"t0": time.time()})
    calls = []

    def start(cid, force=False):
        calls.append((cid, force))
        return PendingThread(done=True), {"ok": True}

    monkeypatch.setattr(proc, "start_pin", start)
    started = time.monotonic()
    assert proc.background_pin(pending, CID)
    assert time.monotonic() - started < 0.5
    for _ in range(100):
        if calls:
            break
        time.sleep(0.005)
    assert calls == [(CID, True)]
    counters = store.snapshot()["counters"]
    assert counters["pin_background"] == 1
    assert counters["pin_background_refresh"] == 1
    assert "pin_background_failed" not in counters




def test_background_pin_retries_failed_refresh(tmp_path, monkeypatch):
    import time

    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    proc = fetchd.Processor(make_args(""), store)

    class DoneThread:
        def is_alive(self):
            return False

        def join(self, timeout=None):
            return None

    pending = (DoneThread(), {"t0": time.time()})
    calls = []

    def start(cid, force=False):
        calls.append((cid, force))
        return DoneThread(), {"ok": len(calls) == 3}

    monkeypatch.setattr(fetchd_processor, "PIN_BACKGROUND_RETRY_DELAYS", (0, 0))
    monkeypatch.setattr(proc, "start_pin", start)
    assert proc.background_pin(pending, CID)
    deadline = time.time() + 1
    while len(calls) < 3 and time.time() < deadline:
        time.sleep(0.005)
    assert calls == [(CID, True), (CID, False), (CID, False)]
    counters = store.snapshot()["counters"]
    assert counters["pin_background_refresh"] == 1
    assert "pin_background_failed" not in counters


def test_dedup_hit_keeps_pinning_in_background(tmp_path, monkeypatch):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    proc = fetchd.Processor(make_args(""), store)
    store.image_done(fetchd.image_key(CID), "ok", cid=CID, nbytes=10)
    calls = []
    monkeypatch.setattr(fetchd_processor, "ipfs_present", lambda *_: True)
    monkeypatch.setattr(proc, "start_pin", lambda cid, force=False: calls.append((cid, force)) or (object(), {}))
    monkeypatch.setattr(proc, "background_pin", lambda pin, cid: True)
    cand = fetchd.Candidate("test", "solana", "mint", "mint", "X", image_ref=CID)
    assert proc.process(cand)
    assert calls == [(CID, False)]
    assert proc.t["pin_pending"] is True
    assert store.snapshot()["counters"]["images_dedup_hit"] == 1


def test_pin_scoped_by_node(monkeypatch):
    calls=[]
    monkeypatch.setattr(fetchd_transport,'ipfs_pin',lambda api,cid:calls.append(api))
    for api in ("a","b","b"):
        fetchd.start_pin(api,CID)[0].join(1)
    assert calls==["a","b"]


def test_partial_root_is_not_complete(monkeypatch):
    # Same hash encoded as dag-pb and raw. Only raw is necessarily a single block.
    pb = 'bafybei' + CID[7:]
    assert fetchd.decode_cid(pb)[0] == fetchd.CODEC_DAG_PB
    monkeypatch.setattr(fetchd_transport, "ipfs_block_size", lambda *_: 123)
    monkeypatch.setattr(fetchd_transport, "ipfs_api", lambda *a, **kw: b'{"Keys":{}}')
    assert fetchd.ipfs_present('test', CID)
    assert not fetchd.ipfs_present('test', pb)
    monkeypatch.setattr(fetchd_transport, "ipfs_api", lambda *a, **kw: json.dumps({"Keys": {pb: {}}}).encode())
    assert fetchd.ipfs_present('test', pb)


def test_early_roots_coalesces(monkeypatch):
    import threading
    started = threading.Event()
    release = threading.Event()
    calls = []

    def send(*args):
        calls.append(args)
        started.set()
        release.wait(2)

    early = fetchd.EarlyRoots("sock", "api", send)
    try:
        assert not early.offer("https://example.org/logo.png")
        assert not early.offer("ipfs://" + CID + "/subpath")
        assert early.offer("ipfs://" + CID)
        assert started.wait(1)
        assert not early.offer(CID)
        assert calls == [("sock", "api", CID, fetchd.MAX_META_BYTES, 6.5)]
    finally:
        release.set()


def test_chord_delta(monkeypatch):
    seq = iter([[], [{"token": "old", "image": "a"}],
                [{"token": "old", "image": "a"}, {"token": "new", "image": "b"}],
                [{"token": "old", "image": "c"}]])
    monkeypatch.setattr(fetchd_ingest, "json_get", lambda _: {"tokens": next(seq)})
    src = fetchd.SolanaChordSource(None, None, delta=True)
    emitted = []
    src.emit = emitted.append
    for _ in range(4):
        src.tick()
    assert [(x.token, x.image_ref) for x in emitted] == [("new", "b"), ("old", "c")]


def test_pump_create_event_decode_and_logs_scope():
    mint = bytes(range(32))
    uri = "https://example.test/metadata.json"

    def field(value):
        raw = value.encode()
        return len(raw).to_bytes(4, "little") + raw

    payload = (fetchd.PUMP_CREATE_DISCRIMINATOR + field("Name") + field("SYM") + field(uri) + mint)
    assert fetchd.decode_pump_create_event(payload) == (fetchd.b58encode(mint), uri)
    assert fetchd.decode_pump_create_event(b"bad") is None
    encoded = base64.b64encode(payload).decode()
    inside = fetchd.pump_create_events_from_logs([
        "Program " + fetchd.PUMP_PROGRAM + " invoke [1]",
        "Program data: " + encoded,
        "Program " + fetchd.PUMP_PROGRAM + " success",
    ])
    assert inside == [(fetchd.b58encode(mint), uri)]
    outside = fetchd.pump_create_events_from_logs(["Program data: " + encoded])
    assert outside == []


def test_split_ws_urls_dedupes():
    assert fetchd.split_ws_urls("wss://one.example, wss://two.example,wss://one.example") == [
        "wss://one.example", "wss://two.example"]
    assert fetchd.split_ws_urls("") == []


def test_feed_source_description_sanitizes_endpoint():
    from types import SimpleNamespace
    src = SimpleNamespace(name="pumpdev", wss_url="wss://user:secret@example.com:443/ws?token=1")
    row = fetchd.describe_source(src)
    assert row == dict(source="pumpdev", chain="solana", kind="websocket",
                       status="starting", endpoint="wss://example.com:443")
    assert "secret" not in json.dumps(row) and "token=1" not in json.dumps(row)

    rpc = SimpleNamespace(name="bsc-flap-rpc", endpoint="",
                          args=SimpleNamespace(bsc_rpc="https://user:secret@bsc.example:443/rpc?token=1"))
    row = fetchd.describe_source(rpc)
    assert row["chain"] == "bsc" and row["kind"] == "rpc_poll"
    assert row["endpoint"] == "https://bsc.example:443"
    assert "secret" not in json.dumps(row) and "token=1" not in json.dumps(row)


def test_python_module_ownership():
    assert fetchd.Signal.__module__.endswith("fetchd_core")
    assert fetchd.Candidate.__module__.endswith("fetchd_core")
    assert fetchd.http_get.__module__.endswith("fetchd_transport")
    assert fetchd.Store.__module__.endswith("fetchd_store")
    assert fetchd.PumpPortalWSSource.__module__.endswith("fetchd_ingest")
    assert fetchd.Processor.__module__.endswith("fetchd_processor")
    assert fetchd.main.__module__.endswith("fetchd_control")


def test_control_default_processor_class_is_imported():
    assert fetchd_control.Processor is fetchd_processor.Processor


def test_direct_task_sends_symbolic_upstream(monkeypatch):
    requests = []

    def capture(path, target, data, headers, timeout, limit):
        requests.append((target, json.loads(data)))
        return json.dumps(dict(cid=CID, blocks=1, root_peer="peer")).encode()

    monkeypatch.setattr(fetchd_transport, "unix_post", capture)
    fetchd.direct_warm("socket", "api", CID, fetchd.MAX_IMAGE_BYTES, 6, "solana", upstream=fetchd.PUMP_GATEWAY)
    assert requests[0][0] == "/v1/tasks"
    assert requests[0][1]["upstream"] == "pump"
    fetchd.direct_warm("socket", "api", CID, fetchd.MAX_IMAGE_BYTES, 6, "solana", upstream="https://unknown.example")
    assert "upstream" not in requests[1][1]


def test_warm_uses_engine_without_python_transport_race(tmp_path, monkeypatch):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = make_args("")
    args.accelerator_socket = "sock"
    proc = fetchd.Processor(args, store)
    monkeypatch.setattr(fetchd_processor, "ipfs_present", lambda *_: False)
    monkeypatch.setattr(proc, "start_pin",
                        lambda cid, force=False: (_ for _ in ()).throw(AssertionError("python pin used")))
    monkeypatch.setattr(fetchd_processor, "direct_warm",
                        lambda *a, **kw: fetchd.FetchResult(200, b"", 3, via="direct", winner="direct:peer", pin_pending=True))
    monkeypatch.setattr(fetchd_processor, "race_verified",
                        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("python race used")))
    warm = proc.warm_cid(CID, upstream_gateway=fetchd.PUMP_GATEWAY, timeout=1)
    assert warm.ok and warm.via == "direct" and warm.pin_pending
    assert store.snapshot()["counters"]["direct_written"] == 1


def test_warm_direct_miss_does_not_duplicate_engine_race(tmp_path, monkeypatch):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = make_args("")
    args.accelerator_socket = "sock"
    proc = fetchd.Processor(args, store)
    monkeypatch.setattr(fetchd_processor, "ipfs_present", lambda *_: False)
    monkeypatch.setattr(proc, "start_pin", lambda cid, force=False: None)
    monkeypatch.setattr(proc, "wait_pin", lambda *a: (False, "pin_timeout"))

    def miss(*args, **kwargs):
        raise OSError("local RPC 502")

    monkeypatch.setattr(fetchd_processor, "direct_warm", miss)
    monkeypatch.setattr(fetchd_processor, "race_verified",
                        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("duplicate python race")))
    warm = proc.warm_cid(CID, timeout=1)
    assert not warm.ok and warm.error == "direct_miss"
    assert store.snapshot()["counters"]["direct_miss"] == 1


def test_direct_pin_posts_timeout(monkeypatch):
    requests = []

    def capture(path, target, data, headers, timeout, limit):
        requests.append((target, json.loads(data), timeout))
        return json.dumps(dict(cid=CID, state="pending", pin_pending=True, error="")).encode()

    monkeypatch.setattr(fetchd_transport, "unix_post", capture)
    ack = fetchd.direct_pin("socket", CID, timeout=2.5)
    assert requests == [("/v1/pin", {"cid": CID, "timeout_ms": 2500}, 3.5)]
    assert ack["state"] == "pending" and ack["pin_pending"]


def test_warm_local_pin_falls_back_to_legacy_on_missing_endpoint(tmp_path, monkeypatch):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = make_args("")
    args.accelerator_socket = "sock"
    proc = fetchd.Processor(args, store)

    def missing(*args, **kwargs):
        raise OSError("local RPC 404")

    legacy = []
    monkeypatch.setattr(fetchd_processor, "ipfs_present", lambda *_: True)
    monkeypatch.setattr(fetchd_processor, "direct_pin", missing)
    monkeypatch.setattr(proc, "start_pin", lambda cid, force=False: legacy.append(cid) or None)
    monkeypatch.setattr(proc, "background_pin", lambda pin, cid: True)
    warm = proc.warm_cid(CID, timeout=1)
    assert warm.ok and warm.via == "local" and warm.pin_pending
    assert legacy == [CID]
    assert store.snapshot()["counters"]["pin_engine_miss"] == 1


def test_wait_managed_pin_uses_engine_receipt(tmp_path, monkeypatch):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = make_args("")
    args.accelerator_socket = "sock"
    proc = fetchd.Processor(args, store)
    monkeypatch.setattr(fetchd_processor, "direct_pin",
                        lambda path, cid, timeout=0: {"cid": cid, "state": "ok", "pin_pending": False})
    monkeypatch.setattr(proc, "wait_pin", lambda *a: (_ for _ in ()).throw(AssertionError("legacy wait used")))
    assert proc.wait_managed_pin(True, None, CID, 3) == (True, "")


def test_path_image_uses_engine_pin_without_legacy_pin(tmp_path, monkeypatch):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = make_args("")
    args.accelerator_socket = "sock"
    proc = fetchd.Processor(args, store)
    calls = []
    monkeypatch.setattr(fetchd_processor, "ipfs_present", lambda *_: False)
    monkeypatch.setattr(proc, "engine_pin", lambda cid: calls.append(("engine", cid)) or {"cid": cid, "pin_pending": False})
    monkeypatch.setattr(proc, "start_pin",
                        lambda cid, force=False: (_ for _ in ()).throw(AssertionError("legacy pin used")))
    monkeypatch.setattr(proc, "fetch_ipfs",
                        lambda *a: fetchd.FetchResult(200, b"\x89PNG\r\n\x1a\nimage", 3, winner="upstream"))
    monkeypatch.setattr(proc, "wait_managed_pin",
                        lambda use_engine, pin, cid, timeout: calls.append(("wait", use_engine, pin, cid, timeout)) or (True, ""))
    cand = fetchd.Candidate("test", "solana", "mint", "mint", "X", image_ref="ipfs://" + CID + "/image.png")
    assert proc.process_cid_path_image(cand, "img:x", CID, cand.image_ref, None)
    assert ("engine", CID) in calls
    wait = next(c for c in calls if c[0] == "wait")
    assert wait[1] and wait[2] is None and wait[3:] == (CID, args.pin_wait)


def test_unixfs_path_ref_uses_gateway_canonical_escaping(monkeypatch):
    monkeypatch.setenv("ENABLE_UNIXFS_PATHS", "1")
    root = "QmUNLLsPACCz1vLxQVkXqqLX5R1X345qqfHbsf67hvA3Nn"
    assert fetchd.image_path_ref("ipfs://" + root + "/logo%2Bdark.png") == "ipfs://" + root + "/logo+dark.png"
    assert fetchd.image_path_ref("ipfs://" + root + "/logo dark.png") == "ipfs://" + root + "/logo%20dark.png"
    assert fetchd.image_path_ref("ipfs://" + root + "/l'oiseau.png") == "ipfs://" + root + "/l%27oiseau.png"
    assert fetchd.image_path_ref("ipfs://" + root + "/a,b;c=d@e:f$g&h.png") == "ipfs://" + root + "/a,b;c=d@e:f$g&h.png"
