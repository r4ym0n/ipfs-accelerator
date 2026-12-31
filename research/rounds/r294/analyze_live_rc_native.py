#!/usr/bin/env python3
"""Analyze R294 live RC.6 vs native events."""
import datetime as dt
import heapq
import json
from pathlib import Path
import statistics
import sys


def percentile(xs, q):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    return round(xs[min(len(xs) - 1, int(len(xs) * q))], 2)


def mean(xs):
    xs = list(xs)
    return round(sum(xs) / len(xs), 2) if xs else None


def number(row, *keys):
    for key in keys:
        value = row.get(key) if isinstance(row, dict) else None
        if isinstance(value, (int, float)):
            return float(value)
    return 0.0


def snapshots(rows):
    start = end = None
    for row in rows:
        if row.get("kind") in ("start", "measure_start"):
            start = row.get("snapshot") or {}
        if row.get("kind") == "end":
            end = row.get("snapshot") or {}
    return start or {}, end or {}


def usage_delta(before, after):
    out = {}
    for name in ("native", "backing", "engine", "fetchd"):
        b = (before.get("proc") or {}).get(name) or {}
        a = (after.get("proc") or {}).get(name) or {}
        out[name] = {
            "cpu_s": round(max(0, number(a, "cpu_s") - number(b, "cpu_s")), 3),
            "rss_kib_end": int(number(a, "rss_kib")),
        }
    for name in ("native", "backing"):
        b = ((before.get("kubo") or {}).get(name) or {}).get("bw") or {}
        a = ((after.get("kubo") or {}).get(name) or {}).get("bw") or {}
        out[name].update({
            "libp2p_in_bytes": int(max(0, number(a, "TotalIn") - number(b, "TotalIn"))),
            "libp2p_out_bytes": int(max(0, number(a, "TotalOut") - number(b, "TotalOut"))),
        })
    eb = ((before.get("engine") or {}).get("bandwidth") or {})
    ea = ((after.get("engine") or {}).get("bandwidth") or {})
    out["engine"].update({
        "bitswap_in_bytes": int(max(0, number(ea, "bitswap_in") - number(eb, "bitswap_in"))),
        "bitswap_out_bytes": int(max(0, number(ea, "bitswap_out") - number(eb, "bitswap_out"))),
        "total_in_bytes": int(max(0, number(ea, "total_in") - number(eb, "total_in"))),
        "total_out_bytes": int(max(0, number(ea, "total_out") - number(eb, "total_out"))),
    })
    return out


def parse_time(s):
    try:
        text = s.replace("Z", "+00:00")
        if "." in text:
            head, tail = text.split(".", 1)
            frac, zone = tail, ""
            for marker in ("+", "-"):
                if marker in tail:
                    frac, zone = tail.split(marker, 1)
                    zone = marker + zone
                    break
            text = head + "." + frac[:6].ljust(6, "0") + zone
        return dt.datetime.fromisoformat(text).timestamp()
    except Exception:
        return None


def preheat_summary(log_path, since_ts=None):
    out = {"ingress": 0, "accepted": 0, "preheat_rows": 0, "preheat_ok": 0, "ready_ms": {}, "meta_ms": {}, "image_stage_ms": {}, "ingress_early_ms": {}}
    ready, meta, image, early = [], [], [], []
    try:
        lines = Path(log_path).read_text(errors="replace").splitlines()
    except OSError:
        return out
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        row_ts = parse_time(row.get("at", ""))
        if since_ts is not None and row_ts is not None and row_ts < since_ts:
            continue
        if row.get("event") == "ingress":
            out["ingress"] += 1
            out["accepted"] += int(bool(row.get("accepted")))
            if row.get("accepted") and isinstance(row.get("early_ms"), (int, float)):
                early.append(float(row["early_ms"]))
        if row.get("event") == "preheat" and row.get("attempt") == 1:
            out["preheat_rows"] += 1
            if row.get("ok"):
                out["preheat_ok"] += 1
                for key, arr in (("ready_ms", ready), ("meta_ms", meta), ("image_stage_ms", image)):
                    if isinstance(row.get(key), (int, float)):
                        arr.append(float(row[key]))
    for key, arr in (("ready_ms", ready), ("meta_ms", meta), ("image_stage_ms", image), ("ingress_early_ms", early)):
        out[key] = {"p50": percentile(arr, .5), "p90": percentile(arr, .9), "p95": percentile(arr, .95), "mean": mean(arr), "count": len(arr)}
    return out


def engine_log_summary(log_path, since_ts=None):
    out = {"writebacks": 0, "written_bytes": 0, "http_requests": 0, "http_payload_bytes": 0,
           "external_http_payload_bytes": 0, "http_by_lane": {}, "transfer_payload_bytes": 0,
           "winner_counts": {}, "speculative_writebacks": 0, "speculative_cids": 0}
    speculative_cids = set()
    try:
        lines = Path(log_path).read_text(errors="replace").splitlines()
    except OSError:
        return out
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get("msg") != "bitswap_writeback":
            continue
        row_ts = parse_time(str(row.get("time", "")))
        if since_ts is not None and row_ts is not None and row_ts < since_ts:
            continue
        out["writebacks"] += 1
        out["written_bytes"] += int(row.get("written") or 0)
        if row.get("origin") == "speculative":
            out["speculative_writebacks"] += 1
            speculative_cids.add(str(row.get("cid") or ""))
        winner_key = str(row.get("origin") or "") + ":" + str(row.get("peer") or "")
        out["winner_counts"][winner_key] = out["winner_counts"].get(winner_key, 0) + 1
        for lane, tr in (row.get("http_transfers") or {}).items():
            if not isinstance(tr, dict):
                continue
            payload = int(tr.get("payload_bytes") or 0)
            req = int(tr.get("requests") or 0)
            out["http_requests"] += req
            out["http_payload_bytes"] += payload
            lane_row = out["http_by_lane"].setdefault(str(lane), {"requests": 0, "payload_bytes": 0})
            lane_row["requests"] += req
            lane_row["payload_bytes"] += payload
            if str(lane).startswith(("fallback", "upstream")):
                out["external_http_payload_bytes"] += payload
        for peer, tr in (row.get("transfers") or {}).items():
            if isinstance(tr, dict):
                out["transfer_payload_bytes"] += int(tr.get("bytes") or 0)
    out["speculative_cids"] = len(speculative_cids)
    return out


def advertisements_summary(log_path, since_ts=None):
    rows = []
    try:
        lines = Path(log_path).read_text(errors="replace").splitlines()
    except OSError:
        return {}
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get("event") != "advertisements":
            continue
        ts = parse_time(row.get("at", ""))
        if ts is not None:
            rows.append((ts, row))
    if not rows:
        return {}
    before = None
    for ts, row in rows:
        if since_ts is None or ts <= since_ts:
            before = (ts, row)
    after_ts, after = rows[-1]
    if before is None:
        before = (rows[0][0], {})
    delta = {}
    for key, value in after.items():
        if isinstance(value, (int, float)) and key not in {"probe_queue", "probe_workers", "probe_rate_per_sec", "backfill_ads"}:
            delta[key] = value - int((before[1] or {}).get(key, 0) or 0)
    selected = {k: after.get(k, 0) for k in (
        "checked", "probe_http_read_bytes", "probe_bitswap_fallback_bytes", "direct_image_bytes",
        "meta_written", "image_candidate", "wantsniff_offered", "wantsniff_validated_offered",
        "wantsniff_validated_admitted", "entry_hashes", "probe_enqueued", "probe_queue")}
    return {"baseline_row_at": before[0], "final_row_at": after_ts, "delta": delta, "final_selected": selected}


def b58decode(text):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    value = 0
    for ch in text:
        value = value * 58 + alphabet.index(ch)
    raw = value.to_bytes((value.bit_length() + 7) // 8, "big") if value else b""
    return b"\0" * (len(text) - len(text.lstrip("1"))) + raw


def cid_digest_key(cid):
    try:
        if cid.startswith("Qm"):
            raw = b58decode(cid)
        elif cid.startswith("b"):
            text = cid[1:].upper()
            text += "=" * ((8 - len(text) % 8) % 8)
            import base64
            raw = base64.b32decode(text)
        else:
            return cid
        return raw[-32:].hex() if len(raw) >= 32 else cid
    except Exception:
        return cid


def writeback_index(log_path):
    out = {}
    try:
        lines = Path(log_path).read_text(errors="replace").splitlines()
    except OSError:
        return out
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get("msg") != "bitswap_writeback":
            continue
        if row.get("result") != "verified" or row.get("write_ok") is not True:
            continue
        ts = parse_time(str(row.get("time", "")))
        if ts is None:
            continue
        cid = str(row.get("cid") or "")
        out.setdefault(cid_digest_key(cid), []).append({
            "t": ts, "origin": row.get("origin"), "peer": row.get("peer"), "cid": cid,
            "total_ms": row.get("total_ms"),
        })
    return out


def usage_file_summary(path):
    rows = []
    try:
        for line in Path(path).read_text().splitlines():
            try:
                rows.append(json.loads(line))
            except ValueError:
                pass
    except OSError:
        return {}
    rows = [r for r in rows if isinstance(r.get("cpu_s"), (int, float))]
    if len(rows) < 2:
        return {}
    first, last = rows[0], rows[-1]
    dt = max(0.001, last["t"] - first["t"])
    cpu_delta = max(0.0, last["cpu_s"] - first["cpu_s"])
    return {
        "first_t": first["t"], "last_t": last["t"], "cpu_s_end_total": round(last["cpu_s"], 3),
        "cpu_s_observed_delta": round(cpu_delta, 3), "cpu_fraction_observed": round(cpu_delta / dt, 4),
        "rss_kib_end": int(last.get("rss_kib") or 0), "samples": len(rows),
    }


def analyze(events_path, engine_log_path=None):
    rows = [json.loads(x) for x in Path(events_path).read_text().splitlines() if x.strip()]
    races = [r for r in rows if r.get("kind") == "race"]
    out = {"events": sum(1 for r in rows if r.get("kind") == "event"), "races": len(races)}
    thresholds = [500, 1000, 3000, 5000, 10000]
    for arm in ("native", "accelerator"):
        vals, meta_ms, image_ms, sizes = [], [], [], []
        status = {}
        success = {str(x): 0 for x in thresholds}
        for race in races:
            row = (race.get("arms") or {}).get(arm) or {}
            st = row.get("status", "missing")
            status[st] = status.get(st, 0) + 1
            if st == "ok":
                ms = float(row.get("ms") or 0)
                vals.append(ms)
                if isinstance((row.get("metadata") or {}).get("ms"), (int, float)):
                    meta_ms.append(float(row["metadata"]["ms"]))
                if isinstance((row.get("image") or {}).get("ms"), (int, float)):
                    image_ms.append(float(row["image"]["ms"]))
                sizes.append(int((row.get("image") or {}).get("bytes") or 0))
                for threshold in thresholds:
                    if ms <= threshold:
                        success[str(threshold)] += 1
        out[arm] = {
            "status": status,
            "ready_success": success,
            "ready_success_ratio": {k: round(v / len(races), 4) if races else None for k, v in success.items()},
            "ready_ms": {"p50": percentile(vals, .5), "p90": percentile(vals, .9), "p95": percentile(vals, .95), "mean": mean(vals), "count": len(vals)},
            "metadata_ms": {"p50": percentile(meta_ms, .5), "p90": percentile(meta_ms, .9), "p95": percentile(meta_ms, .95)},
            "image_ms": {"p50": percentile(image_ms, .5), "p90": percentile(image_ms, .9), "p95": percentile(image_ms, .95)},
            "image_bytes": {"p50": percentile(sizes, .5), "p95": percentile(sizes, .95)},
        }
    both = []
    conflicts = []
    acc_rescues, native_faster_unique = [], []
    for race in races:
        n = (race.get("arms") or {}).get("native") or {}
        a = (race.get("arms") or {}).get("accelerator") or {}
        if n.get("status") == a.get("status") == "ok":
            both.append((race, float(n.get("ms") or 0), float(a.get("ms") or 0)))
            if ((n.get("metadata") or {}).get("sha") != (a.get("metadata") or {}).get("sha")
                    or (n.get("image") or {}).get("sha") != (a.get("image") or {}).get("sha")):
                conflicts.append(race.get("metadata_cid"))
        elif a.get("status") == "ok":
            acc_rescues.append({"cid": race.get("metadata_cid"), "native_status": n.get("status"), "accelerator_ms": a.get("ms")})
        elif n.get("status") == "ok":
            native_faster_unique.append({"cid": race.get("metadata_cid"), "accelerator_status": a.get("status"), "native_ms": n.get("ms")})
    measure_start = next((r.get("t") for r in rows if r.get("kind") == "measure_start"), None)
    buckets = {}
    if isinstance(measure_start, (int, float)):
        for race in races:
            event_t = race.get("event_t")
            if not isinstance(event_t, (int, float)):
                continue
            idx = int((event_t - measure_start) // 300)
            buckets.setdefault(idx, []).append(race)
    bucket_rows = []
    for idx in sorted(buckets):
        group = buckets[idx]
        nv, av, pd, okpairs = [], [], [], 0
        for race in group:
            n = (race.get("arms") or {}).get("native") or {}
            a = (race.get("arms") or {}).get("accelerator") or {}
            if n.get("status") == "ok":
                nv.append(float(n.get("ms") or 0))
            if a.get("status") == "ok":
                av.append(float(a.get("ms") or 0))
            if n.get("status") == a.get("status") == "ok":
                okpairs += 1
                pd.append(float(n.get("ms") or 0) - float(a.get("ms") or 0))
        bucket_rows.append({
            "bucket": idx, "start_s": idx * 300, "races": len(group),
            "native_ok": len(nv), "accelerator_ok": len(av),
            "native_p50": percentile(nv, .5), "accelerator_p50": percentile(av, .5),
            "native_le1s": sum(x <= 1000 for x in nv), "accelerator_le1s": sum(x <= 1000 for x in av),
            "paired_delta_p50": percentile(pd, .5), "paired_ok": okpairs,
        })
    out["time_buckets_300s"] = bucket_rows
    # Model whether the harness measurement executor could have queued work.
    # Service time is approximated by the slower arm plus a small process overhead.
    queue_races = sorted(
        (race for race in races if isinstance(race.get("event_t"), (int, float))),
        key=lambda race: race["event_t"],
    )
    for overhead_ms in (0, 20, 100):
        ends = []
        delays = []
        max_concurrent = 0
        for race in queue_races:
            event_t = race["event_t"]
            arms = race.get("arms") or {}
            service_ms = max(
                float(((arms.get("native") or {}).get("ms")) or 0),
                float(((arms.get("accelerator") or {}).get("ms")) or 0),
            ) + overhead_ms
            while ends and ends[0] <= event_t:
                heapq.heappop(ends)
            if len(ends) < 8:
                start_t = event_t
            else:
                start_t = heapq.heappop(ends)
            heapq.heappush(ends, start_t + service_ms / 1000)
            delays.append((start_t - event_t) * 1000)
            max_concurrent = max(max_concurrent, len(ends))
        out[f"measurement_queue_model_{overhead_ms}ms_overhead"] = {
            "delay_p50_ms": percentile(delays, .5), "delay_p95_ms": percentile(delays, .95),
            "delay_max_ms": round(max(delays or [0]), 2), "over_10ms": sum(x > 10 for x in delays),
            "max_concurrent_after_start": max_concurrent,
        }
    deltas = [n - a for _, n, a in both]
    out["paired"] = {
        "both_ok": len(both),
        "delta_native_minus_accelerator_ms": {"p50": percentile(deltas, .5), "mean": mean(deltas), "p90": percentile(deltas, .9)},
        "accelerator_faster": sum(1 for x in deltas if x > 0),
        "native_faster": sum(1 for x in deltas if x < 0),
        "equal": sum(1 for x in deltas if x == 0),
    }
    large = []
    for race, nms, ams in both:
        n = (race.get("arms") or {}).get("native") or {}
        a = (race.get("arms") or {}).get("accelerator") or {}
        size = max(int((n.get("image") or {}).get("bytes") or 0), int((a.get("image") or {}).get("bytes") or 0))
        if size >= 1024 * 1024:
            large.append((size, nms, ams))
    large_deltas = [n - a for _, n, a in large]
    out["large_image_pairs"] = {
        "count": len(large),
        "bytes_p50": percentile([x[0] for x in large], .5),
        "native_ready_ms": {"p50": percentile([x[1] for x in large], .5), "p95": percentile([x[1] for x in large], .95)},
        "accelerator_ready_ms": {"p50": percentile([x[2] for x in large], .5), "p95": percentile([x[2] for x in large], .95)},
        "delta_native_minus_accelerator_ms": {"p50": percentile(large_deltas, .5), "mean": mean(large_deltas)},
        "accelerator_faster": sum(1 for x in large_deltas if x > 0),
        "native_faster": sum(1 for x in large_deltas if x < 0),
    }
    out["digest_conflicts"] = conflicts
    out["accelerator_strict_rescues"] = acc_rescues
    out["native_strict_rescues"] = native_faster_unique
    if engine_log_path:
        writebacks = writeback_index(engine_log_path)
        overlaps = []
        for race in races:
            event_t = race.get("event_t")
            if not isinstance(event_t, (int, float)):
                continue
            acc = (race.get("arms") or {}).get("accelerator") or {}
            nat = (race.get("arms") or {}).get("native") or {}
            hits = []
            for stage, cid in (("metadata", race.get("metadata_cid")), ("image", acc.get("image_cid"))):
                if not cid:
                    continue
                for row in writebacks.get(cid_digest_key(str(cid)), []):
                    if row["t"] <= event_t and row.get("origin") == "speculative":
                        hits.append({
                            "stage": stage, "age_s": round(event_t - row["t"], 2),
                            "peer": row.get("peer"), "writeback_cid": row.get("cid"),
                            "cid_form_changed": row.get("cid") != cid,
                        })
            if hits:
                overlaps.append({
                    "token": race.get("token"), "hits": hits,
                    "native_ms": nat.get("ms"), "accelerator_ms": acc.get("ms"),
                    "delta_ms": (nat.get("ms") - acc.get("ms")) if isinstance(nat.get("ms"), (int, float)) and isinstance(acc.get("ms"), (int, float)) else None,
                })
        out["speculative_writeback_overlaps"] = overlaps
        out["speculative_overlap_count"] = len(overlaps)
        overlap_tokens = {x["token"] for x in overlaps}
        ov, non = [], []
        for race, nms, ams in both:
            (ov if race.get("token") in overlap_tokens else non).append((nms, ams))
        def effect(rows):
            deltas = [n - a for n, a in rows]
            return {
                "count": len(rows),
                "native_p50": percentile([n for n, _ in rows], .5),
                "accelerator_p50": percentile([a for _, a in rows], .5),
                "delta_p50": percentile(deltas, .5),
                "accelerator_le_50ms": sum(a <= 50 for _, a in rows),
                "native_le_1000ms": sum(n <= 1000 for n, _ in rows),
                "accelerator_le_1000ms": sum(a <= 1000 for _, a in rows),
                "native_le_500ms": sum(n <= 500 for n, _ in rows),
                "accelerator_le_500ms": sum(a <= 500 for _, a in rows),
            }
        out["speculative_overlap_effect"] = {"overlap": effect(ov), "no_overlap": effect(non)}
    start, end = snapshots(rows)
    out["cost_delta"] = usage_delta(start, end)
    return out


def main():
    events = sys.argv[1]
    out = analyze(events, sys.argv[3] if len(sys.argv) > 3 else None)
    rows = [json.loads(x) for x in Path(events).read_text().splitlines() if x.strip()]
    since = next((r.get("t") for r in rows if r.get("kind") == "measure_start"), None)
    if len(sys.argv) > 2:
        out["preheat_log"] = preheat_summary(sys.argv[2], since)
        out["ipni_probe_log"] = advertisements_summary(sys.argv[2], since)
    if len(sys.argv) > 3:
        out["engine_log"] = engine_log_summary(sys.argv[3], since)
    out["wantsniff_usage"] = usage_file_summary(Path(events).parent / "wantsniff-usage.jsonl")
    print(json.dumps(out, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
