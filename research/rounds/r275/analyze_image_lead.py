#!/usr/bin/env python3
"""Analyze R275 same-window source race and validated image-CID lead."""
import argparse
import json
import os
from collections import Counter
import statistics
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")

from fetchd_core import cid_identity_key, split_ipfs_ref  # noqa: E402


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
        return "", ""
    return cid, cid_identity_key(cid)


def load(path):
    rows = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]
    start = next((r for r in rows if r.get("type") == "source_event" and r.get("source") == "run"
                  and r.get("event") == "start"), {})
    end = next((r for r in reversed(rows) if r.get("type") == "source_event" and r.get("source") == "run"
                and r.get("event") == "end"), {})
    items = {}
    images = {}
    source_events = {}
    for row in rows:
        if row.get("type") == "observation":
            cid, identity = metadata_identity(row.get("uri"))
            if not identity:
                continue
            item = items.setdefault(identity, {"cid": cid, "identity": identity, "sources": {}, "mints": set(),
                                               "observations": 0, "first_mono_ns": 0, "first_source": "",
                                               "pumpdev_events": []})
            item["observations"] += 1
            item["mints"].add(row.get("mint") or "")
            source = row.get("source") or ""
            if source == "pumpdev" and row.get("mono_ns"):
                item["pumpdev_events"].append(row["mono_ns"])
            source_events[source] = source_events.get(source, 0) + 1
            mono = row.get("mono_ns") or 0
            if mono and mono < item["sources"].get(source, float("inf")):
                item["sources"][source] = mono
            if mono and (not item["first_mono_ns"] or mono < item["first_mono_ns"]):
                item["first_mono_ns"] = mono
                item["first_source"] = source
        elif row.get("type") == "image_cid":
            key = (row.get("metadata_identity"), row.get("arm"))
            if key[0]:
                images[key] = row
    return rows, start, end, items, images, source_events


def analyze(path, warmup=10, target_ms=500):
    rows, start, end, items, images, source_events = load(path)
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
        identity = item["identity"]
        accelerated = images.get((identity, "accelerated"), {})
        pump_image = images.get((identity, "pumpdev"), {})
        public_image = images.get((identity, "public-ws"), {})
        pump_t = item["sources"]["pumpdev"]
        public_t = item["sources"].get("solana-logs-public")
        row = {
            "metadata_identity": identity,
            "cid": item["cid"],
            "mint_count": len([x for x in item["mints"] if x]),
            "observations": item["observations"],
            "first_source": item["first_source"],
            "source_mono_ns": {k: v for k, v in sorted(item["sources"].items())},
            "pumpdev_event_mono_ns": pump_t,
            "first_observation_before_pumpdev_ms": round((pump_t - item["first_mono_ns"]) / 1e6, 3),
        }
        for source in sorted(item["sources"]):
            row[source + "_before_pumpdev_ms"] = round((pump_t - item["sources"][source]) / 1e6, 3)
        for arm, image in (("accelerated", accelerated), ("pumpdev_baseline", pump_image), ("public_baseline", public_image)):
            valid = bool(image.get("validated")) and image.get("validated_mono_ns")
            row[arm + "_validated"] = valid
            row[arm + "_transport"] = image.get("transport") or ""
            row[arm + "_status"] = image.get("status") or 0
            row[arm + "_bytes"] = image.get("bytes") or 0
            if valid:
                row[arm + "_image"] = image.get("image")
                row[arm + "_validated_mono_ns"] = image["validated_mono_ns"]
                row[arm + "_fetch_ms"] = round(image.get("total_ms", 0), 3)
                row[arm + "_trigger_source"] = image.get("trigger_source")
            else:
                row[arm + "_error"] = image.get("error") or image.get("transport_error") or "missing"
        if accelerated.get("validated_mono_ns"):
            row["accelerated_before_pumpdev_event_ms"] = round((pump_t - accelerated["validated_mono_ns"]) / 1e6, 3)
        if accelerated.get("validated_mono_ns") and pump_image.get("validated_mono_ns"):
            row["paired_net_lead_vs_pumpdev_ms"] = round((pump_image["validated_mono_ns"] - accelerated["validated_mono_ns"]) / 1e6, 3)
        if accelerated.get("validated_mono_ns") and public_t:
            row["accelerated_before_public_event_ms"] = round((public_t - accelerated["validated_mono_ns"]) / 1e6, 3)
        if accelerated.get("validated_mono_ns") and public_image.get("validated_mono_ns"):
            row["paired_net_lead_vs_public_ms"] = round((public_image["validated_mono_ns"] - accelerated["validated_mono_ns"]) / 1e6, 3)
        out_rows.append(row)

    event_rows = []
    for item in items.values():
        first_pump = min(item["pumpdev_events"], default=0)
        accelerated = images.get((item["identity"], "accelerated"), {})
        validated_ns = accelerated.get("validated_mono_ns") if accelerated.get("validated") else 0
        for pump_t in item["pumpdev_events"]:
            if warm_ns and pump_t < warm_ns:
                continue
            row = {"metadata_identity": item["identity"], "first_use_event": pump_t == first_pump}
            if validated_ns:
                row["accelerated_before_pumpdev_event_ms"] = round((pump_t - validated_ns) / 1e6, 3)
            event_rows.append(row)

    def values(name):
        return [r[name] for r in out_rows if isinstance(r.get(name), (int, float))]

    def hits(name):
        return sum(1 for r in out_rows if isinstance(r.get(name), (int, float)) and r[name] >= target_ms)

    def event_values(name, first_use=None):
        return [r[name] for r in event_rows if isinstance(r.get(name), (int, float))
                and (first_use is None or r["first_use_event"] == first_use)]

    def event_hits(first_use=None):
        rows = [r for r in event_rows if first_use is None or r["first_use_event"] == first_use]
        return sum(1 for r in rows if r.get("accelerated_before_pumpdev_event_ms", -float("inf")) >= target_ms), len(rows)

    n = len(out_rows)
    summary = {
        "input": os.path.abspath(path),
        "warmup_seconds": warmup,
        "target_ms": target_ms,
        "duration_actual_ms": end.get("duration_actual_ms"),
        "denominator_unique_first_use_metadata_with_pumpdev": n,
        "unique_metadata_observed": len(items),
        "pumpdev_event_rows_for_denominator_metadata": sum(r["observations"] for r in out_rows),
        "copycat_or_repeat_observation_rows": sum(max(0, r["observations"] - 1) for r in out_rows),
        "pumpdev_event_cohort": {
            "events": len(event_rows),
            "first_use_events": sum(1 for r in event_rows if r["first_use_event"]),
            "repeat_or_copycat_events": sum(1 for r in event_rows if not r["first_use_event"]),
            "accelerated_before_event_all": dist(event_values("accelerated_before_pumpdev_event_ms")),
            "accelerated_before_event_first_use": dist(event_values("accelerated_before_pumpdev_event_ms", True)),
            "accelerated_before_event_repeat": dist(event_values("accelerated_before_pumpdev_event_ms", False)),
            "target_hit_all": (lambda x: {"count": x[0], "denominator": x[1], "ratio": round(x[0] / x[1], 4) if x[1] else None})(event_hits()),
            "target_hit_first_use": (lambda x: {"count": x[0], "denominator": x[1], "ratio": round(x[0] / x[1], 4) if x[1] else None})(event_hits(True)),
            "target_hit_repeat": (lambda x: {"count": x[0], "denominator": x[1], "ratio": round(x[0] / x[1], 4) if x[1] else None})(event_hits(False)),
        },
        "source_observation_rows": source_events,
        "first_source_counts": {},
        "first_observation_before_pumpdev_zero_fetch_upper_bound": dist(values("first_observation_before_pumpdev_ms")),
        "accelerated_validated": sum(1 for r in out_rows if r.get("accelerated_validated")),
        "pumpdev_baseline_validated": sum(1 for r in out_rows if r.get("pumpdev_baseline_validated")),
        "public_baseline_validated": sum(1 for r in out_rows if r.get("public_baseline_validated")),
        "accelerated_fetch_ms": dist(values("accelerated_fetch_ms")),
        "pumpdev_baseline_fetch_ms": dist(values("pumpdev_baseline_fetch_ms")),
        "public_baseline_fetch_ms": dist(values("public_baseline_fetch_ms")),
        "accelerated_transports": dict(Counter(r.get("accelerated_transport") or "none" for r in out_rows)),
        "pumpdev_baseline_transports": dict(Counter(r.get("pumpdev_baseline_transport") or "none" for r in out_rows)),
        "accelerated_before_pumpdev_event": dist(values("accelerated_before_pumpdev_event_ms")),
        "paired_net_lead_vs_pumpdev": dist(values("paired_net_lead_vs_pumpdev_ms")),
        "accelerated_before_public_event": dist(values("accelerated_before_public_event_ms")),
        "paired_net_lead_vs_public": dist(values("paired_net_lead_vs_public_ms")),
        "target_hits": {
            "first_observation_zero_fetch_at_least_target_before_pumpdev": {
                "count": hits("first_observation_before_pumpdev_ms"), "ratio": round(hits("first_observation_before_pumpdev_ms") / n, 4) if n else None,
            },
            "accelerated_image_cid_at_least_target_before_pumpdev_event": {
                "count": hits("accelerated_before_pumpdev_event_ms"), "ratio": round(hits("accelerated_before_pumpdev_event_ms") / n, 4) if n else None,
            },
            "paired_net_at_least_target_vs_pumpdev": {
                "count": hits("paired_net_lead_vs_pumpdev_ms"), "ratio": round(hits("paired_net_lead_vs_pumpdev_ms") / n, 4) if n else None,
            },
            "accelerated_image_cid_at_least_target_before_public_event": {
                "count": hits("accelerated_before_public_event_ms"), "ratio": round(hits("accelerated_before_public_event_ms") / n, 4) if n else None,
            },
            "paired_net_at_least_target_vs_public": {
                "count": hits("paired_net_lead_vs_public_ms"), "ratio": round(hits("paired_net_lead_vs_public_ms") / n, 4) if n else None,
            },
        },
        "errors": {},
    }
    for row in out_rows:
        summary["first_source_counts"][row["first_source"]] = summary["first_source_counts"].get(row["first_source"], 0) + 1
        for arm in ("accelerated", "pumpdev_baseline", "public_baseline"):
            err = row.get(arm + "_error")
            if err:
                key = arm + ":" + err
                summary["errors"][key] = summary["errors"].get(key, 0) + 1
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
    print(json.dumps(summary["target_hits"], indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
