import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "research/rounds/r276"))

import analyze_upload_gap  # noqa: E402
import observe_upload_gap  # noqa: E402

CID = "bafkreiafbz2mckys6fnnllcj3bepycoyevx62dngkw5yf7akmli4tsdekq"


def write_rows(path, rows):
    with open(path, "w", encoding="utf-8") as out:
        for row in rows:
            out.write(json.dumps(row) + "\n")


def test_cid_sha256_multihash_hex():
    mh = observe_upload_gap.cid_sha256_multihash_hex(CID)
    assert mh.startswith("1220")
    assert len(mh) == 68
    assert observe_upload_gap.cid_sha256_multihash_hex("") == ""


def test_parse_http_date_ms():
    assert observe_upload_gap.parse_http_date_ms("Thu, 01 Jan 1970 00:00:01 GMT") == 1000
    assert observe_upload_gap.parse_http_date_ms("bad") == 0


def test_upload_gap_analysis_first_use_target(tmp_path):
    start_ns = 1_000_000_000_000
    pump_ns = start_ns + 20_000_000_000
    scan_ns = start_ns + 10_000_000_000
    mh = observe_upload_gap.cid_sha256_multihash_hex(CID)
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": start_ns, "time_ms": 100000},
        {"type": "ipni_entry", "mh": mh, "scan_mono_ns": scan_ns, "scan_time_ms": 109000,
         "object_last_modified_ms": 108000, "ad_depth": 0, "page": 0, "entry_index": 3},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns, "time_ms": 119000},
        {"type": "observation", "source": "helius-preprocessed", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": start_ns + 19_000_000_000, "time_ms": 118500},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 30000},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_upload_gap.analyze(str(path), warmup=10, target_ms=500)
    row = out_rows[0]
    assert row["scan_before_pumpdev_ms"] == 10000.0
    assert row["scan_before_preprocessed_ms"] == 9000.0
    assert row["object_modified_before_pumpdev_ms"] == 11000
    first = summary["first_use_within_window_cohort"]
    assert first["denominator"] == 1
    assert first["scan_before_pumpdev_target"]["count"] == 1
    assert first["scan_before_preprocessed_target"]["count"] == 1
    assert first["object_modified_before_pumpdev_target"]["count"] == 1


def test_upload_gap_analysis_repeat_cohort_and_negative_lead(tmp_path):
    start_ns = 1_000_000_000_000
    pump_ns = start_ns + 20_000_000_000
    scan_ns = pump_ns + 100_000_000
    mh = observe_upload_gap.cid_sha256_multihash_hex(CID)
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": start_ns, "time_ms": 100000},
        {"type": "ipni_entry", "mh": mh, "scan_mono_ns": scan_ns, "scan_time_ms": 120100,
         "object_last_modified_ms": 120000, "ad_depth": 1, "page": 2, "entry_index": 1},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns, "time_ms": 120000},
        {"type": "observation", "source": "helius-preprocessed", "mint": "mint2", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns - 100_000_000, "time_ms": 119900},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_upload_gap.analyze(str(path), warmup=10, target_ms=500)
    assert out_rows[0]["scan_before_pumpdev_ms"] == -100.0
    assert summary["first_use_within_window_cohort"]["denominator"] == 0
    assert summary["repeat_or_copycat_cohort"]["denominator"] == 1
    assert summary["repeat_or_copycat_cohort"]["scan_before_pumpdev_target"]["count"] == 0


def test_reset_output_truncates_existing_capture(tmp_path):
    path = tmp_path / "capture.jsonl"
    path.write_text("old\n", encoding="utf-8")
    observe_upload_gap.reset_output(str(path))
    assert path.read_text(encoding="utf-8") == ""


def test_entries_page_failure_is_queued_for_retry():
    class Recorder:
        def __init__(self):
            self.rows = []

        def emit(self, row):
            self.rows.append(row)

    recorder = Recorder()
    scanner = observe_upload_gap.IPNIScanner(recorder, duration=1)

    def fail(_key):
        raise ValueError("404")

    scanner.objects.get = fail
    scanner.scan_entries("ad1", "entries1", 0, 123)
    assert scanner.retry_entries == [("ad1", "entries1", 0, 123)]
    assert scanner.stats["entry_retries"] == 1
    assert any(row.get("event") == "entries_retry" for row in recorder.rows)

    class Pool:
        def __init__(self):
            self.jobs = []

        def submit(self, fn, *args):
            self.jobs.append((fn, args))

    pool = Pool()
    scanner.submit_entry_retries(pool)
    assert scanner.retry_entries == []
    assert pool.jobs == [(scanner.scan_entries, ("ad1", "entries1", 0, 123))]


def test_duplicate_entry_rows_feed_creation_oracle(tmp_path):
    start_ns = 1_000_000_000_000
    pump_ns = start_ns + 20_000_000_000
    scan_ns = start_ns + 10_000_000_000
    mh = observe_upload_gap.cid_sha256_multihash_hex(CID)
    rows = [
        {"type": "source_event", "source": "run", "event": "start", "mono_ns": start_ns, "time_ms": 100000},
        {"type": "ipni_entry", "mh": mh, "scan_mono_ns": scan_ns, "scan_time_ms": 109000,
         "object_last_modified_ms": 108000, "ad_last_modified_ms": 108500,
         "ad_depth": 0, "page": 0, "entry_index": 3},
        {"type": "ipni_entry_duplicate", "mh": mh, "scan_mono_ns": scan_ns + 1_000_000_000,
         "scan_time_ms": 110000, "object_last_modified_ms": 100000,
         "ad_last_modified_ms": 100500, "ad_depth": 2, "page": 1, "entry_index": 8},
        {"type": "observation", "source": "pumpdev", "mint": "mint1", "uri": "ipfs://" + CID,
         "mono_ns": pump_ns, "time_ms": 119000},
        {"type": "source_event", "source": "run", "event": "end", "duration_actual_ms": 30000},
    ]
    path = tmp_path / "rows.jsonl"
    write_rows(path, rows)
    summary, out_rows = analyze_upload_gap.analyze(str(path), warmup=10, target_ms=500)
    row = out_rows[0]
    assert row["scan_before_pumpdev_ms"] == 10000.0
    assert row["object_modified_before_pumpdev_ms"] == 19000
    assert row["scan_after_object_modified_ms"] == 9000
    assert row["entry_to_ad_publish_ms"] == 500
    assert row["ipni_object_oracle_from_duplicate"] is True
    assert summary["ipni_duplicate_entry_rows"] == 1


def test_ad_fetch_failure_is_retried_independently_of_seen_head():
    class Recorder:
        def __init__(self):
            self.rows = []

        def emit(self, row):
            self.rows.append(row)

    class Pool:
        def __init__(self):
            self.jobs = []

        def submit(self, fn, *args):
            self.jobs.append((fn, args))

    recorder = Recorder()
    scanner = observe_upload_gap.IPNIScanner(recorder, duration=1)
    scanner.seen_ads.add("head-ad")
    calls = []

    def get(key):
        calls.append(key)
        if len(calls) == 1:
            raise ValueError("404")
        return ({"Provider": observe_upload_gap.PROVIDER,
                 "PreviousID": {"/": ""},
                 "Entries": {"/": "entries1"},
                 "IsRm": False}, 10, 123000)

    scanner.objects.get = get
    pool = Pool()
    scanner.scan_ad_chain(pool, "bad-ad", 2, 5)
    assert scanner.retry_ads == [("bad-ad", 2, 5)]
    scanner.submit_ad_retries(pool)
    assert scanner.retry_ads == []
    assert "bad-ad" in scanner.seen_ads
    assert pool.jobs == [(scanner.scan_entries, ("bad-ad", "entries1", 2, 123000))]
    assert any(row.get("type") == "ipni_ad" and row.get("key") == "bad-ad" for row in recorder.rows)
