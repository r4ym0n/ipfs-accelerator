import base64
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "research/rounds/r279"))

import verify_prehash  # noqa: E402

CID = "bafkreiafbz2mckys6fnnllcj3bepycoyevx62dngkw5yf7akmli4tsdekq"


def test_image_cid_accepts_ipfs_uri_and_gateway_url():
    assert verify_prehash.image_cid("ipfs://" + CID) == CID
    assert verify_prehash.image_cid("https://ipfs.io/ipfs/" + CID) == CID
    assert verify_prehash.image_cid("https://example.test/image.png") == ""


def test_collect_dedupes_validated_image_rows(tmp_path):
    path = tmp_path / "rows.jsonl"
    rows = [
        {"type": "image_cid", "validated": True, "cid": "meta1", "arm": "ipni", "image": "ipfs://" + CID},
        {"type": "image_cid", "validated": True, "cid": "meta2", "arm": "accelerated", "image": "https://ipfs.io/ipfs/" + CID},
        {"type": "image_cid", "validated": False, "cid": "meta3", "arm": "ipni", "image": "ipfs://" + CID},
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    out = verify_prehash.collect([str(path)])
    assert len(out) == 1
    assert out[0]["cid"] == CID
    assert out[0]["metadata_count"] == 2
    assert out[0]["arms"] == ["accelerated", "ipni"]
    assert out[0]["codec"] == 85


def test_collect_ipni_images_tracks_exact_candidate_sightings(tmp_path):
    path = tmp_path / "rows.jsonl"
    rows = [
        {"type": "ipni_image", "image_cid": CID, "image_block_kind": "raw_image"},
        {"type": "ipni_image", "image_cid": CID, "image_block_kind": "raw_image"},
        {"type": "ipni_probe", "object_size": 100},
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    out = verify_prehash.collect_ipni_images([str(path)])
    key = verify_prehash.cid_key(CID)
    assert out[key]["count"] == 2
    assert out[key]["kinds"] == ["raw_image"]


def test_evenly_keeps_endpoints_deterministically():
    rows = [{"cid": str(i)} for i in range(11)]
    assert [row["cid"] for row in verify_prehash.evenly(rows, 4)] == ["0", "3", "7", "10"]
    assert verify_prehash.evenly(rows, 0) == rows



def test_cid_key_normalizes_cidv0_and_cidv1_dagpb():
    cidv0 = "QmNYZmCZ7VwMfup8UEbJqm7Q939dzZy41hFh54dpAtW3q8"
    parsed = verify_prehash.f.decode_cid(cidv0)
    codec, code, digest = parsed
    encoded = bytes([1, codec, code, len(digest)]) + digest
    cidv1 = "b" + base64.b32encode(encoded).decode().lower().rstrip("=")
    assert verify_prehash.cid_key(cidv0) == verify_prehash.cid_key(cidv1)
