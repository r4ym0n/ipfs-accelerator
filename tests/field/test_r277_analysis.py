import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "research/rounds/r277"))
sys.path.insert(0, str(ROOT / "research/rounds/r275"))
sys.path.insert(0, str(ROOT / "services/fetchd/src"))

import analyze_union_lead  # noqa: E402
import observe_image_lead as r275  # noqa: E402
import observe_union_lead  # noqa: E402
from fetchd_core import cid_identity_key  # noqa: E402

CID = "bafkreiafbz2mckys6fnnllcj3bepycoyevx62dngkw5yf7akmli4tsdekq"


def write_rows(path, rows):
    with open(path, "w", encoding="utf-8") as out:
        for row in rows:
            out.write(json.dumps(row) + "\n")


def test_cid_from_multihash_and_unixfs_metadata():
    content = json.dumps({"name": "n", "symbol": "s", "image": "ipfs://" + CID}, separators=(",", ":")).encode()
    block = r275.small_unixfs_node(content)
    mh_hex = "1220" + hashlib.sha256(block).hexdigest()
    cid = observe_union_lead.cid_from_multihash_hex(mh_hex, 0x70)
    assert cid.startswith("bafy")
    assert observe_union_lead.single_block_unixfs_data(block) == content
    kind, image, extracted = observe_union_lead.metadata_content_kind(block)
    assert kind == "pb"
    assert image == "ipfs://" + CID
    assert extracted == content
    assert cid_identity_key(cid).startswith("112:18:")


def test_union_analysis_uses_earliest_ipni_or_chain(tmp_path):
    start_ns = 1_000_000_000_000
    pump_ns = start_ns + 20_000_000_000
    public_ns = start_ns + 22_000_000_000
    identity = cid_identity_key(CID)
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": start_ns, "time_ms": 100000},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns, "time_ms": 120000},
        {"type": "observation", "source": "solana-logs-public", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": public_ns, "time_ms": 122000},
        {"type": "image_cid", "arm": "ipni", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": start_ns + 10_000_000_000,
         "total_ms": 100, "transport": "gateway-v3"},
        {"type": "image_cid", "arm": "accelerated", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": start_ns + 19_500_000_000,
         "total_ms": 100, "transport": "ipfs.filebase.io"},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 30000},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_union_lead.analyze(str(path), warmup=10, target_ms=500)
    row = out_rows[0]
    assert row["union_arm"] == "ipni"
    assert row["union_before_pumpdev_ms"] == 10000.0
    assert row["chain_before_pumpdev_ms"] == 500.0
    assert summary["target_hits"]["union_before_pumpdev"]["count"] == 1
    assert summary["target_hits"]["chain_before_pumpdev"]["count"] == 1
    assert summary["target_hits"]["union_before_public"]["count"] == 1
    assert summary["validated"] == {"chain": 1, "ipni": 1, "union": 1}


def test_union_analysis_incremental_hit(tmp_path):
    start_ns = 1_000_000_000_000
    pump_ns = start_ns + 20_000_000_000
    public_ns = start_ns + 20_600_000_000
    identity = cid_identity_key(CID)
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": start_ns, "time_ms": 100000},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns, "time_ms": 120000},
        {"type": "observation", "source": "solana-logs-public", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": public_ns, "time_ms": 120600},
        {"type": "image_cid", "arm": "ipni", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": start_ns + 19_800_000_000,
         "total_ms": 100, "transport": "gateway-v3"},
        {"type": "image_cid", "arm": "accelerated", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": start_ns + 20_200_000_000,
         "total_ms": 100, "transport": "ipfs.filebase.io"},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 30000},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_union_lead.analyze(str(path), warmup=10, target_ms=500)
    assert out_rows[0]["chain_before_public_ms"] == 400.0
    assert out_rows[0]["union_before_public_ms"] == 800.0
    assert summary["target_hits"]["chain_before_public"]["count"] == 0
    assert summary["target_hits"]["union_before_public"]["count"] == 1
    assert summary["union_incremental_target_hits"]["over_chain_before_public"] == 1


class NotFoundResponse:
    status = 404

    def getheader(self, name):
        return ""

    def read(self, limit=-1):
        return b""


class NotFoundConn:
    def request(self, *args, **kwargs):
        pass

    def getresponse(self):
        return NotFoundResponse()


def test_probe_uses_filebase_fallback_for_gateway_replication_lag(monkeypatch):
    content = json.dumps({"name": "n", "symbol": "s", "image": "ipfs://" + CID}, separators=(",", ":")).encode()
    mh_hex = "1220" + hashlib.sha256(content).hexdigest()
    raw_cid = observe_union_lead.cid_from_multihash_hex(mh_hex, 0x55)
    calls = []

    def fallback(cid, timeout=4):
        calls.append(cid)
        return 206, content, len(content), ""

    monkeypatch.setattr(observe_union_lead, "fetch_filebase_prefix", fallback)
    result = observe_union_lead.probe_entry_metadata(mh_hex, NotFoundConn())
    assert calls == [raw_cid]
    assert result["validated"] is True
    assert result["kind"] == "raw_token_ipfs"
    assert result["transport"] == "ipfs.filebase.io"
    assert result["cid"] == raw_cid
