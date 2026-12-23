import json

import importlib.util
from pathlib import Path

obs_path = Path(__file__).with_name("observe_active_perception.py")
spec = importlib.util.spec_from_file_location("r249_obs", obs_path)
obs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(obs)

CID = "bafkreibi4qdb4btsyyw3avl37pwycodexcr4tegsap5atvcy6weo3ydjrq"


def test_extract_ipfs_texts_from_calldata():
    raw = b"\x12\x34\x56\x78" + b"x" * 32 + CID.encode() + b"\x00" + CID.encode()
    assert obs.extract_ipfs_texts("0x" + raw.hex()) == [CID]
    assert obs.extract_ipfs_texts("0x1234") == []


def test_metadata_json_plain_object():
    payload = json.dumps({"name": "n", "symbol": "s", "image": "ipfs://" + CID}).encode()
    obj, inline = obs.metadata_json(payload)
    assert not inline and obj["image"].endswith(CID)


def test_collect_status_ads_includes_head_and_current():
    hist = {"HeadAd": "baguqeeraaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "CurrentAd": "baguqeerabbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
    found = obs.collect_status_ads({"ScanHistory": [hist], "ProcessingHistory": []})
    assert (hist["HeadAd"], "ScanHistory.HeadAd", hist) in found
    assert (hist["CurrentAd"], "ScanHistory.CurrentAd", hist) in found


def test_mh_key_handles_multibyte_multihash_codes(monkeypatch):
    monkeypatch.setattr(obs.fetchd, "decode_cid", lambda _cid: (0x55, 0x1300, b"abc"))
    assert obs.mh_key("untrusted") == (obs.write_varint(0x1300) + b"\x03abc").hex()


def test_locked_output_creates_parent_directory(tmp_path):
    path = tmp_path / "new" / "observation.jsonl"
    out = obs.locked_output(str(path))
    try:
        assert path.exists()
    finally:
        out.close()
