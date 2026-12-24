import json
import threading

import importlib.util
from pathlib import Path

def load_module(name, filename):
    path = Path(__file__).with_name(filename)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


obs = load_module("r249_obs", "observe_active_perception.py")
scanner_compare = load_module("r249_scanner_compare", "compare_scanner_events.py")
calldata = load_module("r249_calldata", "check_bsc_calldata.py")
analyzer = load_module("r249_analyzer", "analyze_active_perception.py")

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


def test_scanner_compare_ignores_events_after_head_shutdown(tmp_path):
    header = "metadata_mh,event_t,metadata_state,image_state\n"
    rows = header + "aa,150,scan_before,scan_before\nlate,250,scan_before,scan_before\n"
    status_csv = tmp_path / "status.csv"
    head_csv = tmp_path / "head.csv"
    status_csv.write_text(rows)
    head_csv.write_text(rows)
    head_jsonl = tmp_path / "head.jsonl"
    head_jsonl.write_text('{"kind":"head_start","t":100}\n{"kind":"head_end","t":200}\n')
    out = tmp_path / "summary.json"
    scanner_compare.compare(str(status_csv), str(head_csv), str(head_jsonl), str(out))
    result = json.loads(out.read_text())
    window = result["windows"]["head_plus_0"]
    assert window["unique_metadata"] == 1
    assert window["metadata"]["status_scan_before"] == 1


def test_rediscovered_backfill_edge_resumes_predecessors(monkeypatch):
    objects = {
        "a": ({"Entries": {}, "PreviousID": {"/": "b"}}, ""),
        "b": ({"Entries": {}, "PreviousID": {"/": "c"}}, ""),
        "c": ({"Entries": {}, "PreviousID": {}}, ""),
    }
    monkeypatch.setattr(obs, "http_session", lambda: object())
    monkeypatch.setattr(obs, "ipni_json", lambda _session, key: objects[key])
    monkeypatch.setattr(obs, "emit", lambda _row: None)
    scanned = {}
    stop = threading.Event()
    obs.scan_ad("a", 0, "test", {}, stop, scanned, threading.Lock(), obs.MAX_BACKFILL)
    assert "b" not in scanned
    obs.scan_ad("a", 0, "test", {}, stop, scanned, threading.Lock(), 0)
    assert scanned["b"] == 1


def test_calldata_fallback_success_clears_error(monkeypatch):
    calls = []

    def fake_fetch(rpc, tx):
        calls.append((rpc, tx))
        if len(calls) == 1:
            return None
        return {"input": "0x", "to": "0x0"}

    monkeypatch.setattr(calldata, "fetch_tx", fake_fetch)
    monkeypatch.setattr(calldata.time, "sleep", lambda _seconds: None)
    job = {"tx": "0xabc", "tokens": set(), "metadata_cids": set(), "sources": set()}
    row = calldata.inspect(("0xabc", job))
    assert "error" not in row
    assert row["rpc"] == calldata.RPCS[1]


def test_pending_denominator_is_empty_without_subscription():
    confirmed = {"0xabc": [{"t": 50, "source": "bsc-wss-publicnode"}]}
    assert analyzer.confirmed_after_pending_start(confirmed, 0) == set()
    assert analyzer.confirmed_after_pending_start(confirmed, 100) == set()
    assert analyzer.confirmed_after_pending_start(confirmed, 50) == {"0xabc"}
