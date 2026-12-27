import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "research/rounds/r277"))
sys.path.insert(0, str(ROOT / "research/rounds/r275"))
sys.path.insert(0, str(ROOT / "services/fetchd/src"))

import analyze_board_new  # noqa: E402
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
         "image": "ipfs://" + CID, "total_ms": 100, "transport": "gateway-v3"},
        {"type": "image_cid", "arm": "accelerated", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": start_ns + 19_500_000_000,
         "image": "ipfs://" + CID, "total_ms": 100, "transport": "ipfs.filebase.io"},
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
    assert summary["validated"]["chain"] == 1
    assert summary["validated"]["ipni"] == 1
    assert summary["validated"]["union"] == 1
    assert summary["validated"]["union_cid"] == 1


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
         "image": "ipfs://" + CID, "total_ms": 100, "transport": "gateway-v3"},
        {"type": "image_cid", "arm": "accelerated", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": start_ns + 20_200_000_000,
         "image": "ipfs://" + CID, "total_ms": 100, "transport": "ipfs.filebase.io"},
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


def test_image_prefix_candidate_and_union_cid(tmp_path):
    png = b"\x89PNG\r\n\x1a\n" + b"data"
    assert observe_union_lead.image_prefix_kind(png) == 0x55
    row = {}
    mh_hex = "1220" + hashlib.sha256(png).hexdigest()
    observe_union_lead.attach_image_candidate(row, mh_hex, png, False)
    assert row["image_identity"] == cid_identity_key(row["image_cid"])
    assert row["image_prefix_verified"] is False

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
        {"type": "ipni_image", "image_identity": identity, "image_cid": CID,
         "image_prefix_verified": False, "mono_ns": start_ns + 9_000_000_000,
         "time_ms": 109000},
        {"type": "image_cid", "arm": "accelerated", "metadata_identity": identity, "cid": CID,
         "image": "ipfs://" + CID, "validated": True,
         "validated_mono_ns": start_ns + 20_100_000_000,
         "total_ms": 100, "transport": "ipfs.filebase.io"},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 30000},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_union_lead.analyze(str(path), warmup=10, target_ms=500)
    row = out_rows[0]
    assert row["ipni_image_candidate"] is True
    assert row["union_cid_arm"] == "ipni-image"
    assert row["union_cid_before_pumpdev_ms"] == 11000.0
    assert summary["target_hits"]["union_before_pumpdev"]["count"] == 0
    assert summary["target_hits"]["union_cid_before_pumpdev"]["count"] == 1
    assert summary["union_incremental_target_hits"]["union_cid_over_validated_union_before_pumpdev"] == 1


class PrefixConn:
    def __init__(self, body):
        self.body = body
        self.requests = []

    def request(self, *args, **kwargs):
        self.requests.append((args, kwargs))

    def getresponse(self):
        conn = self

        class Response:
            status = 206

            def read(self, limit=-1):
                return conn.body

        return Response()


def test_linked_unixfs_image_root_candidate():
    child_digest = hashlib.sha256(b"child").digest()
    child_cid_bytes = bytes([1, 0x55, 0x12, 0x20]) + child_digest
    link = b"\x0a" + r275.pb_varint(len(child_cid_bytes)) + child_cid_bytes
    link += b"\x18" + r275.pb_varint(16)
    unixfs = b"\x08\x02\x18" + r275.pb_varint(16) + b"\x20" + r275.pb_varint(16)
    root = b"\x0a" + r275.pb_varint(len(unixfs)) + unixfs
    root += b"\x12" + r275.pb_varint(len(link)) + link
    child_cid = observe_union_lead.linked_unixfs_child(root)
    assert child_cid.startswith("bafk")
    mh_hex = "1220" + hashlib.sha256(root).hexdigest()
    row = {}
    conn = PrefixConn(b"\x89PNG\r\n\x1a\n" + b"data")
    observe_union_lead.attach_linked_image_candidate(row, mh_hex, root, conn)
    assert row["image_block_kind"] == "pb_linked_image"
    assert row["image_child_cid"] == child_cid
    assert row["image_identity"] == cid_identity_key(row["image_cid"])


def test_union_analysis_excludes_non_ipfs_image(tmp_path):
    start_ns = 1_000_000_000_000
    pump_ns = start_ns + 20_000_000_000
    identity = cid_identity_key(CID)
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": start_ns, "time_ms": 100000},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns, "time_ms": 120000},
        {"type": "image_cid", "arm": "accelerated", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": start_ns + 10_000_000_000,
         "image": "https://example.com/image.png", "total_ms": 100},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 30000},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_union_lead.analyze(str(path), warmup=10, target_ms=500)
    assert out_rows[0]["union_validated"] is False
    assert out_rows[0]["union_cid"] is False
    assert "chain_before_pumpdev_ms" not in out_rows[0]
    assert summary["target_hits"]["chain_before_pumpdev"]["count"] == 0
    assert summary["target_hits"]["union_before_pumpdev"]["count"] == 0


def test_union_analysis_uses_baseline_image_as_candidate_oracle(tmp_path):
    image_cid = "QmZg9jBiceyo7Mhy3EmpqvVczQCFGhBJXYagxFQtWdroHN"
    image_identity = cid_identity_key(image_cid)
    metadata_identity = cid_identity_key(CID)
    start_ns = 1_000_000_000_000
    pump_ns = start_ns + 20_000_000_000
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": start_ns, "time_ms": 100000},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns, "time_ms": 120000},
        {"type": "ipni_image", "image_identity": image_identity, "image_cid": image_cid,
         "image_prefix_verified": False, "mono_ns": start_ns + 9_000_000_000, "time_ms": 109000},
        {"type": "image_cid", "arm": "pumpdev", "metadata_identity": metadata_identity, "cid": CID,
         "validated": True, "validated_mono_ns": pump_ns + 500_000_000,
         "image": "ipfs://" + image_cid, "total_ms": 500},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 30000},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_union_lead.analyze(str(path), warmup=10, target_ms=500)
    assert out_rows[0]["union_cid_arm"] == "ipni-image"
    assert summary["target_hits"]["union_cid_before_pumpdev"]["count"] == 1
    assert summary["target_hits"]["union_before_pumpdev"]["count"] == 0


def test_union_analysis_public_baseline_stays_on_first_use_mint(tmp_path):
    start_ns = 1_000_000_000_000
    pump_ns = start_ns + 20_000_000_000
    identity = cid_identity_key(CID)
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": start_ns, "time_ms": 100000},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns, "time_ms": 120000},
        {"type": "observation", "source": "solana-logs-public", "mint": "copycat", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns + 10_000_000_000, "time_ms": 130000},
        {"type": "image_cid", "arm": "accelerated", "metadata_identity": identity, "cid": CID,
         "validated": True, "validated_mono_ns": start_ns + 20_100_000_000,
         "image": "ipfs://" + CID, "total_ms": 100},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 30000},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_union_lead.analyze(str(path), warmup=10, target_ms=500)
    assert out_rows[0]["public_mono_ns"] == 0
    assert "union_before_public_ms" not in out_rows[0]
    assert summary["target_hits"]["union_before_public"]["count"] == 0



def test_board_analysis_ends_overlap_when_polling_ends(tmp_path):
    board_rows = [
        {"type": "run", "event": "start", "mono_ns": 0, "time_ms": 0},
        {"type": "board_coin", "mint": "mint1", "image_uri": "ipfs://" + CID,
         "created_timestamp": 1, "mono_ns": 70_000_000_000, "time_ms": 70000},
        {"type": "run", "event": "end", "mono_ns": 80_000_000_000, "time_ms": 80000},
    ]
    union_rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": 0, "time_ms": 0},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": 70_000_000_000, "time_ms": 70000},
        {"type": "observation", "source": "pumpdev", "mint": "mint2", "uri": "ipfs://" + CID,
         "mono_ns": 90_000_000_000, "time_ms": 90000},
        {"type": "image_cid", "arm": "accelerated", "mint": "mint1", "image": "ipfs://" + CID,
         "validated": True, "validated_mono_ns": 95_000_000_000,
         "mono_ns": 95_000_000_000, "time_ms": 95000},
        {"type": "source_event", "source": "run", "event": "end", "mono_ns": 100_000_000_000, "time_ms": 100000},
    ]
    board_path = tmp_path / "board.jsonl"
    union_path = tmp_path / "union.jsonl"
    write_rows(board_path, board_rows)
    write_rows(union_path, union_rows)
    summary, rows = analyze_board_new.analyze(str(board_path), str(union_path), warmup=60)
    assert summary["board_coverage_of_pumpdev"]["denominator"] == 1
    assert len(rows) == 1
    assert rows[0]["mint"] == "mint1"
    assert rows[0]["image_correct"] is True
    assert summary["image_correct"]["count"] == 1
