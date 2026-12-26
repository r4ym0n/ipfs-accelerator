#!/usr/bin/env python3
"""Analyze R276 IPNI visibility versus transaction timing."""
import argparse
import json
import os
import statistics
import sys
from collections import Counter

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")
sys.path.insert(0, ROOT + "/research/rounds/r276")

from fetchd_core import cid_identity_key, split_ipfs_ref  # noqa: E402
from observe_upload_gap import cid_sha256_multihash_hex  # noqa: E402


def pct(values, q):
    if not values:
        return None
    values = sorted(values)
    pos = (len(values) - 1) * q
    lo = int(pos)
    hi = min(len(values) - 1, lo + 1)
    frac = pos - lo
    return round(values[lo] * (1 - frac) + values[hi] * frac, 3)


def dist(values):
    return {"n": len(values), "p10": pct(values, 0.1), "p50": pct(values, 0.5),
            "p90": pct(values, 0.9), "mean": round(statistics.fmean(values), 3) if values else None}


def metadata_identity(uri):
    cid, path = split_ipfs_ref(uri or "")
    if not cid or path:
        return "", "", ""
    identity = cid_identity_key(cid)
    return cid, identity, cid_sha256_multihash_hex(cid)


def load(path):
    rows = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]
    start = next((r for r in rows if r.get("type") == "source_event" and r.get("source") == "run"
                  and r.get("event") == "start"), {})
    end = next((r for r in reversed(rows) if r.get("type") == "source_event" and r.get("source") == "run"
                and r.get("event") == "end"), {})
    scans = {}
    scan_rows = []
    duplicate_scan_rows = []
    duplicate_scans = {}
    ads = {}
    items = {}
    source_events = Counter()
    for row in rows:
        if row.get("type") == "ipni_entry" and row.get("mh"):
            scan_rows.append(row)
            old = scans.get(row["mh"])
            if old is None or row.get("scan_mono_ns", 0) < old.get("scan_mono_ns", 0):
                scans[row["mh"]] = row
        elif row.get("type") == "ipni_entry_duplicate" and row.get("mh"):
            duplicate_scan_rows.append(row)
            duplicate_scans.setdefault(row["mh"], []).append(row)
        elif row.get("type") == "ipni_ad" and row.get("key"):
            old = ads.get(row["key"])
            if old is None or row.get("scan_mono_ns", 0) < old.get("scan_mono_ns", 0):
                ads[row["key"]] = row
        elif row.get("type") == "observation":
            cid, identity, mh = metadata_identity(row.get("uri"))
            if not identity:
                continue
            item = items.setdefault(identity, {"cid": cid, "identity": identity, "mh": mh,
                                               "sources": {}, "time_ms": {}, "mints": set(),
                                               "observations": 0})
            item["observations"] += 1
            item["mints"].add(row.get("mint") or "")
            source = row.get("source") or ""
            source_events[source] += 1
            mono = row.get("mono_ns") or 0
            if mono and mono < item["sources"].get(source, float("inf")):
                item["sources"][source] = mono
                item["time_ms"][source] = row.get("time_ms") or 0
    return rows, start, end, items, scans, scan_rows, duplicate_scan_rows, duplicate_scans, ads, source_events


def analyze(path, warmup=10, target_ms=500):
    rows, start, end, items, scans, scan_rows, duplicate_scan_rows, duplicate_scans, ads, source_events = load(path)
    start_ns = start.get("mono_ns") or 0
    warm_ns = start_ns + warmup * 1e9 if start_ns else 0
    denominator = []
    for item in items.values():
        pump_t = item["sources"].get("pumpdev")
        if not pump_t or (warm_ns and pump_t < warm_ns):
            continue
        denominator.append(item)

    out_rows = []
    for item in sorted(denominator, key=lambda x: x["sources"]["pumpdev"]):
        pump_t = item["sources"]["pumpdev"]
        pump_wall = item["time_ms"].get("pumpdev") or 0
        pre_t = item["sources"].get("helius-preprocessed")
        scan = scans.get(item["mh"]) or {}
        ad = ads.get(scan.get("ad") or "") or {}
        ad_ms = scan.get("ad_last_modified_ms") or ad.get("object_last_modified_ms") or 0
        scan_mono = scan.get("scan_mono_ns") or 0
        scan_wall = scan.get("scan_time_ms") or 0
        object_scan = scan
        if scan:
            for duplicate in duplicate_scans.get(item["mh"], []):
                old_ms = object_scan.get("object_last_modified_ms") or 0
                dup_ms = duplicate.get("object_last_modified_ms") or 0
                if dup_ms and (not old_ms or dup_ms < old_ms):
                    object_scan = duplicate
        object_ms = object_scan.get("object_last_modified_ms") or 0
        object_ad_ms = (object_scan.get("ad_last_modified_ms") or
                        ads.get(object_scan.get("ad") or "", {}).get("object_last_modified_ms") or 0)
        first_object_ms = scan.get("object_last_modified_ms") or 0
        row = {
            "metadata_identity": item["identity"], "cid": item["cid"], "mh": item["mh"],
            "mint_count": len([x for x in item["mints"] if x]),
            "observations": item["observations"],
            "first_use_within_window": len([x for x in item["mints"] if x]) <= 1,
            "pumpdev_mono_ns": pump_t,
            "preprocessed_mono_ns": pre_t or 0,
            "ipni_matched": bool(scan),
        }
        if pre_t:
            row["preprocessed_before_pumpdev_ms"] = round((pump_t - pre_t) / 1e6, 3)
        if scan:
            row.update({
                "ipni_scan_mono_ns": scan_mono,
                "ipni_scan_time_ms": scan_wall,
                "ipni_object_last_modified_ms": object_ms,
                "ipni_first_object_last_modified_ms": first_object_ms,
                "ipni_object_oracle_from_duplicate": object_scan.get("type") == "ipni_entry_duplicate",
                "ipni_ad_last_modified_ms": ad_ms,
                "ipni_object_oracle_ad_last_modified_ms": object_ad_ms,
                "ipni_ad_depth": scan.get("ad_depth"),
                "ipni_page": scan.get("page"),
                "ipni_entry_index": scan.get("entry_index"),
                "scan_before_pumpdev_ms": round((pump_t - scan_mono) / 1e6, 3),
            })
            if pre_t:
                row["scan_before_preprocessed_ms"] = round((pre_t - scan_mono) / 1e6, 3)
            if object_ms and pump_wall:
                row["object_modified_before_pumpdev_ms"] = round(pump_wall - object_ms, 3)
                row["scan_after_object_modified_ms"] = round(scan_wall - object_ms, 3)
            if ad_ms and pump_wall:
                row["ad_modified_before_pumpdev_ms"] = round(pump_wall - ad_ms, 3)
                row["scan_after_ad_modified_ms"] = round(scan_wall - ad_ms, 3)
            if object_ad_ms and object_ms:
                row["entry_to_ad_publish_ms"] = object_ad_ms - object_ms
        leads = [r for r in (row.get("scan_before_pumpdev_ms"), row.get("preprocessed_before_pumpdev_ms"))
                 if isinstance(r, (int, float))]
        if leads:
            row["earliest_signal_before_pumpdev_ms"] = max(leads)
        out_rows.append(row)

    def values(name):
        return [r[name] for r in out_rows if isinstance(r.get(name), (int, float))]

    def count_where(name, threshold):
        return sum(1 for r in out_rows if isinstance(r.get(name), (int, float)) and r[name] >= threshold)

    first_rows = [r for r in out_rows if r["first_use_within_window"]]
    repeat_rows = [r for r in out_rows if not r["first_use_within_window"]]

    def cohort(rows, label):
        n = len(rows)
        def vals(name):
            return [r[name] for r in rows if isinstance(r.get(name), (int, float))]
        def hits(name, threshold):
            return sum(1 for r in rows if isinstance(r.get(name), (int, float)) and r[name] >= threshold)
        return {
            "label": label,
            "denominator": n,
            "ipni_matched": sum(1 for r in rows if r.get("ipni_matched")),
            "scan_before_pumpdev_positive": hits("scan_before_pumpdev_ms", 0),
            "scan_before_pumpdev_target": {"count": hits("scan_before_pumpdev_ms", target_ms),
                                            "ratio": round(hits("scan_before_pumpdev_ms", target_ms) / n, 4) if n else None},
            "earliest_signal_before_pumpdev_target": {"count": hits("earliest_signal_before_pumpdev_ms", target_ms),
                                                       "ratio": round(hits("earliest_signal_before_pumpdev_ms", target_ms) / n, 4) if n else None},
            "scan_before_preprocessed_target": {"count": hits("scan_before_preprocessed_ms", target_ms),
                                                 "ratio": round(hits("scan_before_preprocessed_ms", target_ms) / n, 4) if n else None},
            "object_modified_before_pumpdev_target": {"count": hits("object_modified_before_pumpdev_ms", target_ms),
                                                       "ratio": round(hits("object_modified_before_pumpdev_ms", target_ms) / n, 4) if n else None},
            "preprocessed_before_pumpdev_ms": dist(vals("preprocessed_before_pumpdev_ms")),
            "earliest_signal_before_pumpdev_ms": dist(vals("earliest_signal_before_pumpdev_ms")),
            "scan_before_pumpdev_ms": dist(vals("scan_before_pumpdev_ms")),
            "scan_before_pumpdev_positive_ms": dist([v for v in vals("scan_before_pumpdev_ms") if v > 0]),
            "scan_after_pumpdev_lateness_ms": dist([-v for v in vals("scan_before_pumpdev_ms") if v < 0]),
            "scan_before_preprocessed_ms": dist(vals("scan_before_preprocessed_ms")),
            "object_modified_before_pumpdev_ms": dist(vals("object_modified_before_pumpdev_ms")),
            "ad_modified_before_pumpdev_ms": dist(vals("ad_modified_before_pumpdev_ms")),
            "entry_to_ad_publish_ms": dist(vals("entry_to_ad_publish_ms")),
            "scan_after_object_modified_ms": dist(vals("scan_after_object_modified_ms")),
            "scan_after_ad_modified_ms": dist(vals("scan_after_ad_modified_ms")),
        }

    scan_lags = [r.get("scan_time_ms", 0) - r.get("object_last_modified_ms", 0)
                 for r in scan_rows if r.get("scan_time_ms") and r.get("object_last_modified_ms")]
    scan_after_ad_lags = [r.get("scan_time_ms", 0) - r.get("ad_last_modified_ms", 0)
                          for r in scan_rows if r.get("scan_time_ms") and r.get("ad_last_modified_ms")]
    entry_to_ad_lags = [r.get("ad_last_modified_ms", 0) - r.get("object_last_modified_ms", 0)
                        for r in scan_rows if r.get("ad_last_modified_ms") and r.get("object_last_modified_ms")]
    summary = {
        "input": os.path.abspath(path),
        "warmup_seconds": warmup,
        "target_ms": target_ms,
        "duration_actual_ms": end.get("duration_actual_ms"),
        "denominator_unique_metadata_with_pumpdev": len(out_rows),
        "unique_metadata_observed": len(items),
        "ipni_first_seen_entry_rows": len(scan_rows),
        "ipni_duplicate_entry_rows": len(duplicate_scan_rows),
        "source_observation_rows": dict(source_events),
        "all_metadata_cohort": cohort(out_rows, "all"),
        "first_use_within_window_cohort": cohort(first_rows, "first_use_within_window"),
        "repeat_or_copycat_cohort": cohort(repeat_rows, "repeat_or_copycat"),
        "scan_position_for_matches": {
            "ad_depth": dict(Counter(str(r.get("ipni_ad_depth")) for r in out_rows if r.get("ipni_matched"))),
            "page": dict(Counter(str(r.get("ipni_page")) for r in out_rows if r.get("ipni_matched"))),
        },
        "scanner_visibility_lag_ms": dist(scan_lags),
        "entry_object_to_ad_publish_ms_all_entries": dist(entry_to_ad_lags),
        "scanner_after_ad_object_ms_all_entries": dist(scan_after_ad_lags),
        "negative_lag_note": "negative leads mean the transaction/source arrived before local IPNI visibility",
    }
    return summary, out_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input")
    parser.add_argument("--out", required=True)
    parser.add_argument("--rows-out", default="")
    parser.add_argument("--warmup", type=float, default=10)
    parser.add_argument("--target-ms", type=float, default=500)
    args = parser.parse_args()
    summary, rows = analyze(args.input, args.warmup, args.target_ms)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as out:
        json.dump(summary, out, indent=2, sort_keys=True)
        out.write("\n")
    if args.rows_out:
        with open(args.rows_out, "w", encoding="utf-8") as out:
            for row in rows:
                out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    print(json.dumps({
        "all": summary["all_metadata_cohort"],
        "first_use": summary["first_use_within_window_cohort"],
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
