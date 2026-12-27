#!/usr/bin/env python3
"""Summarize R300 metadata-CID north-star audit events."""
import argparse
import collections
import datetime as dt
import json
import statistics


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


def preheat_rows(paths):
    out = {}
    for path in paths or []:
        for line in open(path, errors="replace"):
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("event") != "preheat":
                continue
            key = (row.get("token") or row.get("mint"), row.get("meta_cid"))
            if not key[0] or not key[1]:
                continue
            cur = out.setdefault(key, {"attempts": 0, "failures": []})
            cur["attempts"] += 1
            if row.get("ok") and "ready_ms" not in cur:
                cur.update({"ready_ms": row.get("ready_ms"), "ok_attempt": row.get("attempt"),
                            "meta_ms": row.get("meta_ms"), "image_stage_ms": row.get("image_stage_ms")})
            elif not row.get("ok"):
                cur["failures"].append({"attempt": row.get("attempt"), "reason": row.get("reason"),
                                        "meta_ms": row.get("meta_ms"), "image_stage_ms": row.get("image_stage_ms")})
    return out


def heartbeat_stats(paths):
    times = []
    for path in paths or []:
        for line in open(path, errors="replace"):
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("event") != "heartbeat":
                continue
            try:
                times.append(dt.datetime.fromisoformat(str(row.get("at") or "").replace("Z", "+00:00")).timestamp())
            except ValueError:
                pass
    times.sort()
    gaps = [round(b - a, 3) for a, b in zip(times, times[1:])]
    large = [x for x in gaps if x >= 120]
    return {"heartbeat_rows": len(times), "heartbeat_gap_max_s": max(gaps) if gaps else 0,
            "heartbeat_gaps_over_120s": len(large), "suspected_vm_sleep": bool(large)}


def number(row, key):
    value = row.get(key) if isinstance(row, dict) else None
    return float(value) if isinstance(value, (int, float)) else 0.0


def usage_delta(rows):
    start = next((x.get("snapshot") for x in rows if x.get("kind") == "measure_start"), {}) or {}
    end = next((x.get("snapshot") for x in reversed(rows) if x.get("kind") == "end"), {}) or {}
    out = {}
    for name in ("backing", "audit", "engine", "fetchd"):
        before = (start.get("proc") or {}).get(name) or {}
        after = (end.get("proc") or {}).get(name) or {}
        out[name] = {"cpu_s": round(max(0, number(after, "cpu_s") - number(before, "cpu_s")), 3),
                     "rss_kib_end": int(number(after, "rss_kib"))}
    for name in ("backing", "audit"):
        before = ((start.get("kubo") or {}).get(name) or {}).get("bw") or {}
        after = ((end.get("kubo") or {}).get(name) or {}).get("bw") or {}
        out[name].update({"libp2p_in_bytes": int(max(0, number(after, "TotalIn") - number(before, "TotalIn"))),
                          "libp2p_out_bytes": int(max(0, number(after, "TotalOut") - number(before, "TotalOut")))})
    return out


def summarize(rows):
    races = [x for x in rows if x.get("kind") == "race"]
    audits = {(x.get("source_file"), x.get("metadata_cid")): x for x in rows if x.get("kind") == "audit"}
    end = next((x for x in reversed(rows) if x.get("kind") == "end"), {})
    unsupported = []
    nonexistent = []
    valid = []
    for race in races:
        arm = race.get("arm") or {}
        audit = audits.get((race.get("source_file"), race.get("metadata_cid")))
        row = {"token": race.get("token"), "metadata_cid": race.get("metadata_cid"), "status": arm.get("status"),
               "ms": arm.get("ms"), "raw_image_ref": arm.get("raw_image_ref"), "metadata_ms": (arm.get("metadata") or {}).get("ms"),
               "image_ms": (arm.get("image") or {}).get("ms"), "image_cid": arm.get("image_cid"), "image_ref": arm.get("image_ref"),
               "image_bytes": (arm.get("image") or {}).get("bytes"), "metadata_bytes": (arm.get("metadata") or {}).get("bytes"),
               "audit": audit}
        if arm.get("status") == "unsupported_image_ref":
            row["exclusion"] = "unsupported_image_ref"
            unsupported.append(row)
            continue
        if audit and audit.get("classification") in ("nonexistent_metadata", "nonexistent_image", "unsupported_image_ref"):
            row["exclusion"] = audit.get("classification")
            nonexistent.append(row)
            continue
        ph = race.get("preheat_data")
        if ph:
            row["preheat"] = ph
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
    image_bytes = [x["image_bytes"] for x in valid if x["image_bytes"] is not None]
    preheated = [x for x in valid if x.get("preheat")]
    preheat_success = [x for x in preheated if isinstance((x["preheat"] or {}).get("ready_ms"), (int, float)) and x["preheat"]["ready_ms"] <= 5000]
    preheat_ms = [x["preheat"]["ready_ms"] for x in preheat_success]
    probe_success = set((x["token"], x["metadata_cid"]) for x in success)
    preheat_ok = set((x["token"], x["metadata_cid"]) for x in preheat_success)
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
        "preheat_rows_matched": len(preheated),
        "preheat_ready_5s": len(preheat_success),
        "preheat_ready_5s_rate": round(len(preheat_success) / len(valid), 6) if valid else None,
        "preheat_ready_ms_p50": pct(preheat_ms, .5),
        "preheat_ready_ms_p95": pct(preheat_ms, .95),
        "probe_success_preheat_not_ready_5s": len(probe_success - preheat_ok),
        "probe_error_preheat_ready_5s": len(preheat_ok - probe_success),
        "metadata_ms_p50": pct(meta_ms, .5),
        "metadata_ms_p95": pct(meta_ms, .95),
        "image_ms_p50": pct(image_ms, .5),
        "image_ms_p95": pct(image_ms, .95),
        "image_bytes_p50": pct(image_bytes, .5),
        "image_bytes_p95": pct(image_bytes, .95),
        "image_bytes_max": max(image_bytes) if image_bytes else None,
        "pump_suffix_valid": len(pump_valid),
        "pump_suffix_success_5s": len(pump_success),
        "pump_suffix_success_5s_rate": round(len(pump_success) / len(pump_valid), 6) if pump_valid else None,
        "excluded_rows": unsupported + nonexistent,
        "error_rows": errors,
        "healthy": end.get("healthy"),
        "bad": end.get("bad"),
        "submitted": end.get("submitted"),
        "costs": usage_delta(rows),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("events", nargs="+")
    parser.add_argument("--fetchd-log", action="append", default=[])
    args = parser.parse_args()
    rows = []
    for path in args.events:
        for line in open(path, errors="replace"):
            try:
                row = json.loads(line)
                row["source_file"] = path
                rows.append(row)
            except ValueError:
                pass
    if args.fetchd_log and len(args.fetchd_log) != len(args.events):
        parser.error("--fetchd-log count must match events count")
    preheat_by_source = {path: preheat_rows([log]) for path, log in zip(args.events, args.fetchd_log)}
    for row in rows:
        if row.get("kind") == "race":
            key = (row.get("token"), row.get("metadata_cid"))
            row["preheat_data"] = (preheat_by_source.get(row.get("source_file")) or {}).get(key)
    out = summarize(rows)
    out["windows"] = {}
    for source in sorted(set(x.get("source_file") for x in rows)):
        out["windows"][source] = summarize([x for x in rows if x.get("source_file") == source])
        log = (dict(zip(args.events, args.fetchd_log)).get(source) if args.fetchd_log else None)
        if log:
            out["windows"][source].update(heartbeat_stats([log]))
    windows = list(out["windows"].values())
    if len(windows) > 1:
        out["duplicates"] = sum(x.get("duplicates") or 0 for x in windows)
        out["submitted"] = sum(x.get("submitted") or 0 for x in windows)
        out["healthy"] = all(x.get("healthy") for x in windows)
        out["bad"] = {source: window.get("bad") for source, window in out["windows"].items() if window.get("bad")}
        costs = {}
        for window in windows:
            for name, row in (window.get("costs") or {}).items():
                cur = costs.setdefault(name, {"cpu_s": 0.0, "rss_kib_end": 0})
                cur["cpu_s"] += number(row, "cpu_s")
                cur["rss_kib_end"] = max(cur["rss_kib_end"], int(number(row, "rss_kib_end")))
                for key in ("libp2p_in_bytes", "libp2p_out_bytes"):
                    if key in row:
                        cur[key] = cur.get(key, 0) + int(number(row, key))
        for row in costs.values():
            row["cpu_s"] = round(row["cpu_s"], 3)
        out["costs"] = costs
    print(json.dumps(out, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
