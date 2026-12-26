import base64
import json
import sys

sys.path.insert(0, "research/rounds/r275")

import analyze_image_lead
import analyze_source_race
import observe_image_lead
from fetchd_core import cid_identity_key, decode_cid, verify_block


CID = "QmZg9jBiceyo7Mhy3EmpqvVczQCFGhBJXYagxFQtWdroHN"
BODY = base64.b64decode(
    "eyJuYW1lIjoiQVVSQUNPSU4iLCJzeW1ib2wiOiIkQVVSQSIsImRlc2NyaXB0aW9uIjoiQSBtZW1lIGNvaW4gYnVpbHQgYXJvdW5kIOKAnGF1cmHigJ0g4oCUIGNvbmZpZGVuY2UsIGVuZXJneSwgYW5kIG1haW4tY2hhcmFjdGVyIHZpYmVzLiBUaGUgZ29sZGVuIGhhbG8gcmVwcmVzZW50cyBoaWdoIGF1cmEsIHdoaWxlIHRoZSBzaW1wbGUgaG9vZGVkIG1hc2NvdCBrZWVwcyBpdCByZWxhdGFibGUgYW5kIG1lbWUtZnJpZW5kbHkuIiwic2hvd05hbWUiOnRydWUsImltYWdlIjoiaHR0cHM6Ly9pcGZzLmlvL2lwZnMvUW1hbXVhS040S2RWM01ObXM3S1ZTZ2tzem5Ld1lwdGgyNXlVbVBQNjJQMkc2eSIsImNyZWF0ZWRPbiI6Imh0dHBzOi8vcHVtcC5mdW4ifQ=="
)


def test_small_unixfs_node_matches_real_cidv0_metadata():
    block = observe_image_lead.small_unixfs_node(BODY)
    assert verify_block(decode_cid(CID), block)
    assert observe_image_lead.single_block_unixfs_content(block) == BODY
    assert "helius-grpc" in analyze_source_race.REFERENCE_SOURCES


def test_analyze_image_lead_tracks_event_and_net_targets(tmp_path):
    identity = cid_identity_key(CID)
    assert identity
    uri = "https://ipfs.io/ipfs/" + CID
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": 0, "time_ms": 0},
        {"type": "observation", "source": "helius-preprocessed", "mint": "mint", "signature": "sig", "uri": uri, "mono_ns": 9_900_000_000},
        {"type": "observation", "source": "pumpdev", "mint": "mint", "signature": "sig", "uri": uri, "mono_ns": 10_000_000_000},
        {"type": "observation", "source": "solana-logs-public", "mint": "mint", "signature": "sig", "uri": uri, "mono_ns": 11_000_000_000},
        {"type": "image_cid", "arm": "accelerated", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": 9_950_000_000, "image": "ipfs://image", "total_ms": 50},
        {"type": "image_cid", "arm": "pumpdev", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": 10_200_000_000, "image": "ipfs://image", "total_ms": 200},
        {"type": "image_cid", "arm": "public-ws", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": 11_200_000_000, "image": "ipfs://image", "total_ms": 200},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 12000},
    ]
    path = tmp_path / "events.jsonl"
    path.write_text("".join(json.dumps(x) + "\n" for x in rows))
    out = tmp_path / "summary.json"
    analyze_image_lead.sys.argv = ["analyze", str(path), "--out", str(out), "--warmup", "0"]
    analyze_image_lead.main()
    summary = json.loads(out.read_text())
    row_metrics = summary["target_hits"]
    assert summary["denominator_unique_first_use_metadata_with_pumpdev"] == 1
    assert summary["accelerated_before_pumpdev_event"]["p50"] == 50
    assert summary["paired_net_lead_vs_pumpdev"]["p50"] == 250
    assert summary["accelerated_before_public_event"]["p50"] == 1050
    assert row_metrics["accelerated_image_cid_at_least_target_before_public_event"]["count"] == 1
    assert row_metrics["accelerated_image_cid_at_least_target_before_pumpdev_event"]["count"] == 0


def test_observer_error_redacts_endpoint_secret_variants():
    text = observe_image_lead.redacted_exception_text(
        ValueError("bad wss://beta.example/?api-key=abc+xyz and abc%2Bxyz"), ("abc+xyz",))
    assert "abc+xyz" not in text
    assert "abc%2Bxyz" not in text
    assert "<redacted>" in text


def test_endpoint_with_key_preserves_fragment_position():
    url = observe_image_lead.endpoint_with_key("wss://example.test/path?x=1#frag", "key")
    assert url == "wss://example.test/path?x=1&api-key=key#frag"


def test_metadata_race_waits_for_validated_response(monkeypatch):
    import hashlib
    import time
    content = json.dumps({"name": "n", "symbol": "s", "image": "ipfs://image"}, separators=(",", ":")).encode()
    mh = bytes([1, 0x55, 0x12, 0x20]) + hashlib.sha256(content).digest()
    cid = "b" + base64.b32encode(mh).decode().lower().rstrip("=")

    class Response:
        status = 200

        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self, limit=-1):
            return self.body[:limit if limit >= 0 else None]

    def open_url(request, timeout=0):
        host = request.full_url.split("/")[2]
        if host == "gateway-v3.pinata.cloud":
            time.sleep(0.05)
            return Response(content)
        return Response(b"not the metadata")

    monkeypatch.setattr(observe_image_lead.urllib.request, "urlopen", open_url)
    result = observe_image_lead.fetch_verified_metadata(cid, timeout=1)
    assert result["validated"] is True
    assert result["transport"] == "gateway-v3.pinata.cloud"
    assert result["image"] == "ipfs://image"
