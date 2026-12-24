"""Analyze paired baseline/hot-peer accelerator races from R253."""
import json
import statistics
import subprocess
import sys
from collections import Counter


def pct(values, q):
    vals = sorted(x for x in values if x is not None)
    if not vals:
        return None
    pos = (len(vals) - 1) * q / 100
    lo = int(pos)
    hi = min(lo + 1, len(vals) - 1)
    frac = pos - lo
    return round(vals[lo] * (1 - frac) + vals[hi] * frac, 2)


def dist(values):
    vals = [x for x in values if x is not None]
    if not vals:
        return {"n": 0}
    return {
        "n": len(vals),
        "mean": round(statistics.fmean(vals), 2),
        "p50": pct(vals, 50),
        "p90": pct(vals, 90),
        "p95": pct(vals, 95),
        "max": round(max(vals), 2),
        "le_1s": round(sum(x <= 1000 for x in vals) / len(vals), 4),
        "le_3s": round(sum(x <= 3000 for x in vals) / len(vals), 4),
        "le_5s": round(sum(x <= 5000 for x in vals) / len(vals), 4),
    }


def short(peer):
    if not peer:
        return ""
    if peer.startswith("Qmdv6y"):
        return "pinata-v3"
    if peer.startswith("12D3KooWN6"):
        return "WN6"
    if peer.startswith("12D3KooWPt"):
        return "WPt"
    if peer.startswith("12D3KooWAA"):
        return "WAA"
    if peer.startswith("12D3KooWMW"):
        return "WMW"
    if peer.startswith("12D3KooWPW"):
        return "WPW"
    return peer[:10]


def load(path):
    rows = []
    for line in open(path, encoding="utf-8"):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get("kind") == "race":
            rows.append(row)
    return rows


def arm_summary(rows, arm):
    subset = [r["arms"][arm] for r in rows if arm in r.get("arms", {})]
    event_ready = []
    submit_delays = []
    for row in rows:
        x = row.get("arms", {}).get(arm)
        if not x:
            continue
        if row.get("event_t") and x.get("end_t") and x.get("status") == "ok":
            event_ready.append((x["end_t"] - row["event_t"]) * 1000)
        starts = [a.get("start_t") for a in row.get("arms", {}).values() if a.get("start_t")]
        if row.get("event_t") and starts:
            submit_delays.append((min(starts) - row["event_t"]) * 1000)
    ok_ready = [x.get("ready_ms") for x in subset if x.get("status") == "ok"]
    out = {
        "n": len(subset),
        "status": dict(Counter(x.get("status") for x in subset)),
        "metadata_status": dict(Counter(x.get("metadata", {}).get("http_status") for x in subset)),
        "metadata_wall_ms": dist([x.get("metadata_wall_ms") for x in subset]),
        "ready_ms_ok_only": dist(ok_ready),
        "event_to_ready_ms_ok_only": dist(event_ready),
        "submit_delay_ms": dist(submit_delays),
        "success_le_1s_all": round(sum(x.get("status") == "ok" and (x.get("ready_ms") or 999999) <= 1000 for x in subset) / max(1, len(subset)), 4),
        "success_le_3s_all": round(sum(x.get("status") == "ok" and (x.get("ready_ms") or 999999) <= 3000 for x in subset) / max(1, len(subset)), 4),
        "success_le_5s_all": round(sum(x.get("status") == "ok" and (x.get("ready_ms") or 999999) <= 5000 for x in subset) / max(1, len(subset)), 4),
        "metadata_winners": dict(Counter(short(x.get("metadata", {}).get("root_peer")) for x in subset if x.get("metadata", {}).get("http_status") == 200)),
        "image_winners": dict(Counter(short(x.get("image", {}).get("root_peer")) for x in subset if x.get("image", {}).get("http_status") == 200)),
    }
    return out


def paired(rows):
    both = []
    meta_both = []
    hot_only = []
    base_only = []
    deltas = []
    meta_deltas = []
    for row in rows:
        arms = row.get("arms", {})
        b, h = arms.get("base"), arms.get("hot")
        if not b or not h:
            continue
        if b.get("status") == "ok" and h.get("status") == "ok":
            both.append(row)
            deltas.append(h["ready_ms"] - b["ready_ms"])
        elif h.get("status") == "ok" and b.get("status") != "ok":
            hot_only.append(row)
        elif b.get("status") == "ok" and h.get("status") != "ok":
            base_only.append(row)
        if b.get("metadata", {}).get("http_status") == 200 and h.get("metadata", {}).get("http_status") == 200:
            meta_both.append(row)
            meta_deltas.append(h["metadata_wall_ms"] - b["metadata_wall_ms"])
    faster = sum(1 for x in deltas if x < -20)
    slower = sum(1 for x in deltas if x > 20)
    return {
        "both_ok_n": len(both),
        "ready_delta_hot_minus_base_ms": dist(deltas),
        "hot_faster_gt20ms": faster,
        "hot_slower_gt20ms": slower,
        "hot_within_20ms": len(deltas) - faster - slower,
        "hot_only_ok": len(hot_only),
        "base_only_ok": len(base_only),
        "metadata_both_n": len(meta_both),
        "metadata_delta_hot_minus_base_ms": dist(meta_deltas),
    }


def by_chain(rows):
    chains = sorted({r.get("chain") or "unknown" for r in rows})
    out = {}
    for chain in chains:
        part = [r for r in rows if (r.get("chain") or "unknown") == chain]
        out[chain] = {"n": len(part), "base": arm_summary(part, "base"), "hot": arm_summary(part, "hot"), "paired": paired(part)}
    return out


def peer_stats(sock):
    try:
        raw = subprocess.check_output([
            "curl", "-s", "--unix-socket", sock, "http://localhost/v1/peers"
        ], timeout=3)
        row = json.loads(raw)
        for peer in row.get("peers", []):
            peer["label"] = short(peer.get("peer", ""))
        return row
    except Exception as exc:
        return {"error": type(exc).__name__}


def main():
    path = sys.argv[1]
    rows = load(path)
    out = {
        "races": len(rows),
        "base": arm_summary(rows, "base"),
        "hot": arm_summary(rows, "hot"),
        "paired": paired(rows),
        "by_chain": by_chain(rows),
    }
    if len(sys.argv) > 3:
        out["peer_stats"] = {"base": peer_stats(sys.argv[3]), "hot": peer_stats(sys.argv[4])}
    data = json.dumps(out, sort_keys=True, separators=(",", ":"))
    if len(sys.argv) > 2:
        with open(sys.argv[2], "w", encoding="utf-8") as f:
            f.write(data + "\n")
    else:
        print(data)


if __name__ == "__main__":
    main()
