#!/usr/bin/env python3
"""Summarize R300 metadata-CID north-star audit events."""
import collections
import json
import statistics
import sys


def pct(values, q):
    values = sorted(x for x in values if x is not None)
    if not values:
        return None
    return round(values[min(len(values) - 1, int(len(values) * q))], 2)


def wilson_lower(success, total, z=1.959964):
    if not total:
        return None
    phat = success / total
    denom = 1 + z * z / total
    center = (phat + z * z / (2 * total)) / denom
    margin = z * ((phat * (1 - phat) / total + z * z / (4 * total * total)) ** .5) / denom
    return round(center - margin, 6)


def summarize(rows):
    races = [x for x in rows if x.get("kind") == "race"]
    audits = {x.get("metadata_cid"): x for x in rows if x.get("kind") == "audit"}
    end = next((x for x in reversed(rows) if x.get("kind") == "end"), {})
    unsupported = []
    nonexistent = []
    valid = []
    for race in races:
        arm = race.get("arm") or {}
        audit = audits.get(race.get("metadata_cid"))
        row = {"token": race.get("token"), "metadata_cid": race.get("metadata_cid"), "status": arm.get("status"),
               "ms": arm.get("ms"), "metadata_ms": (arm.get("metadata") or {}).get("ms"),
               "image_ms": (arm.get("image") or {}).get("ms"), "image_cid": arm.get("image_cid"),
               "audit": audit}
        if arm.get("status") == "unsupported_image_ref":
            row["exclusion"] = "unsupported_image_ref"
            unsupported.append(row)
            continue
        if audit and audit.get("classification") in ("nonexistent_metadata", "nonexistent_image", "unsupported_image_ref"):
            row["exclusion"] = audit.get("classification")
            nonexistent.append(row)
            continue
        valid.append(row)
    success = [x for x in valid if x["status"] == "ok" and x["ms"] is not None and x["ms"] <= 5000]
    errors = [x for x in valid if not (x["status"] == "ok" and x["ms"] is not None and x["ms"] <= 5000)]
    statuses = collections.Counter(x["status"] for x in valid)
    error_kinds = collections.Counter(x["status"] for x in errors)
    pump_valid = [x for x in valid if str(x["token"]).endswith("pump")]
    pump_success = [x for x in pump_valid if x["status"] == "ok" and x["ms"] is not None and x["ms"] <= 5000]
    success_ms = [x["ms"] for x in success]
    meta_ms = [x["metadata_ms"] for x in valid if x["metadata_ms"] is not None]
    image_ms = [x["image_ms"] for x in valid if x["image_ms"] is not None]
    return {
        "races": len(races),
        "duplicates": end.get("duplicates"),
        "unsupported_image_ref_excluded": len(unsupported),
        "nonexistent_excluded": len(nonexistent),
        "valid_ipfs_denominator": len(valid),
        "success_5s": len(success),
        "success_5s_rate": round(len(success) / len(valid), 6) if valid else None,
        "success_5s_rate_wilson95_lower": wilson_lower(len(success), len(valid)),
        "errors": len(errors),
        "error_rate": round(len(errors) / len(valid), 6) if valid else None,
        "status_counts": dict(sorted(statuses.items())),
        "error_kinds": dict(sorted(error_kinds.items())),
        "ready_ms_p50": pct(success_ms, .5),
        "ready_ms_p95": pct(success_ms, .95),
        "metadata_ms_p50": pct(meta_ms, .5),
        "metadata_ms_p95": pct(meta_ms, .95),
        "image_ms_p50": pct(image_ms, .5),
        "image_ms_p95": pct(image_ms, .95),
        "pump_suffix_valid": len(pump_valid),
        "pump_suffix_success_5s": len(pump_success),
        "pump_suffix_success_5s_rate": round(len(pump_success) / len(pump_valid), 6) if pump_valid else None,
        "excluded_rows": unsupported + nonexistent,
        "error_rows": errors,
        "healthy": end.get("healthy"),
        "bad": end.get("bad"),
        "submitted": end.get("submitted"),
    }


def main():
    rows = []
    for path in sys.argv[1:]:
        for line in open(path, errors="replace"):
            try:
                row = json.loads(line)
                row["source_file"] = path
                rows.append(row)
            except ValueError:
                pass
    out = summarize(rows)
    out["windows"] = {}
    for source in sorted(set(x.get("source_file") for x in rows)):
        out["windows"][source] = summarize([x for x in rows if x.get("source_file") == source])
    print(json.dumps(out, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
