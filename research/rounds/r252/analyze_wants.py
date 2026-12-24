"""Correlate R252 inbound Bitswap wants with chain-event metadata/image CIDs."""
import json
import os
import statistics
import sys
from collections import Counter, defaultdict

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")
import fetchd  # noqa: E402


def rows(path):
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                yield json.loads(line)
            except ValueError:
                pass


def ms(row):
    t = row.get("t") or 0
    return int(round(t * 1000)) if isinstance(t, float) else int(t)


def pct(values, q):
    if not values:
        return None
    values = sorted(values)
    return values[min(len(values) - 1, int((len(values) - 1) * q))]


def median(values):
    return round(statistics.median(values), 2) if values else None


def load_events(path):
    first_event = {}
    event_rows = []
    metadata = {}
    for row in rows(path):
        t = ms(row)
        if row.get("kind") == "event" and row.get("metadata_cid"):
            cid = row["metadata_cid"]
            item = {"t": t, "chain": row.get("chain"), "source": row.get("source"), "token": row.get("token")}
            event_rows.append((cid, item))
            if cid not in first_event or t < first_event[cid]["t"]:
                first_event[cid] = item
        elif row.get("kind") == "metadata" and row.get("status") == "ok" and row.get("metadata_cid"):
            cid = row["metadata_cid"]
            cur = metadata.get(cid)
            if cur is None or t < cur["done_ms"]:
                metadata[cid] = {
                    "fetch_ms": None if row.get("post_window") else ms({"t": row.get("t", 0)}),
                    "done_ms": ms({"t": row.get("done_t", row.get("t", 0))}) if isinstance(row.get("done_t", row.get("t")), float) else int(row.get("done_t", row.get("t", 0))),
                    "image_cid": row.get("image_cid") or "",
                    "image_ref_kind": row.get("image_ref_kind") or "",
                    "hash_verified": row.get("hash_verified"),
                }
    return first_event, metadata, event_rows


def analyze(events_path, wants_path):
    first_event, metadata, event_rows = load_events(events_path)
    want_rows = []
    probes = []
    target_matches = []
    first_want = {}
    cancel_delays = []
    peers = defaultdict(lambda: {
        "wants": 0, "unique_cids": set(), "have": 0, "block": 0, "cancel": 0,
        "streams": 0, "messages": 0, "protocols": set(), "conn_inbound": 0,
    })
    for row in rows(wants_path):
        peer = row.get("remote_peer") or ""
        if row.get("kind") == "want":
            st = peers[peer]
            st["wants"] += 1
            st["unique_cids"].add(row.get("cid") or "")
            if row.get("cancel"):
                st["cancel"] += 1
                key = (peer, row.get("cid") or "")
                if key in first_want:
                    cancel_delays.append(ms(row) - first_want.pop(key))
            elif row.get("want_type") == "Have":
                st["have"] += 1
            elif row.get("want_type") == "Block":
                st["block"] += 1
            if not row.get("cancel"):
                item = {"t": ms(row), "peer": peer, "cid": row.get("cid") or "", "want_type": row.get("want_type")}
                want_rows.append(item)
                first_want.setdefault((peer, item["cid"]), item["t"])
        elif row.get("kind") == "probe_result":
            probes.append(row)
        elif row.get("kind") == "target_match":
            target_matches.append(row)
        elif row.get("stream_open"):
            st = peers[peer]
            st["streams"] += 1
            st["protocols"].add(row.get("protocol") or "")
            if row.get("conn_inbound"):
                st["conn_inbound"] += 1
        elif row.get("kind") == "message":
            peers[peer]["messages"] += 1

    targets = {}
    for cid, ev in first_event.items():
        targets[cid] = {"role": "metadata", "event_ms": ev["t"], "resolve_ms": None, "fetch_ms": (metadata.get(cid) or {}).get("fetch_ms"), "event": ev}
        meta = metadata.get(cid) or {}
        image = meta.get("image_cid") or ""
        if image:
            cur = targets.get(image)
            if cur is None:
                targets[image] = {"role": "image", "event_ms": ev["t"], "resolve_ms": meta.get("done_ms"), "fetch_ms": meta.get("fetch_ms"), "metadata_cids": [cid], "event": ev}
            else:
                cur.setdefault("metadata_cids", []).append(cid)
                if meta.get("done_ms") and (not cur.get("resolve_ms") or meta["done_ms"] < cur["resolve_ms"]):
                    cur["resolve_ms"] = meta["done_ms"]
                if ev["t"] < cur["event_ms"]:
                    cur["event_ms"] = ev["t"]
                    cur["event"] = ev

    hits = []
    for target_cid, target in targets.items():
        first_by_peer = {}
        for want in want_rows:
            if want["cid"] != target_cid:
                continue
            cur = first_by_peer.get(want["peer"])
            if cur is None or want["t"] < cur["t"]:
                first_by_peer[want["peer"]] = want
        for peer, want in first_by_peer.items():
            hit = dict(target)
            hit.update({
                "target_cid": target_cid,
                "peer": peer,
                "want_ms": want["t"],
                "want_type": want["want_type"],
                "after_event_ms": want["t"] - target["event_ms"],
            })
            if target.get("resolve_ms"):
                hit["after_resolve_ms"] = want["t"] - target["resolve_ms"]
            if target.get("fetch_ms"):
                hit["after_fetch_start_ms"] = want["t"] - target["fetch_ms"]
            hits.append(hit)

    peer_scores = {}
    for peer, st in peers.items():
        ph = [h for h in hits if h["peer"] == peer]
        lat = [h["after_event_ms"] for h in ph]
        peer_scores[peer] = {
            "wants": st["wants"], "unique_cids": len(st["unique_cids"]), "have": st["have"],
            "block": st["block"], "cancel": st["cancel"], "streams": st["streams"],
            "messages": st["messages"], "conn_inbound_streams": st["conn_inbound"],
            "protocols": sorted(st["protocols"]),
            "target_hits": len(ph),
            "metadata_hits": sum(1 for h in ph if h["role"] == "metadata"),
            "image_hits": sum(1 for h in ph if h["role"] == "image"),
            "first_hit_after_event_p50_ms": pct(lat, 0.5),
            "first_hit_after_event_min_ms": min(lat) if lat else None,
            "hit_rate_per_1000_unique_cids": round(len(ph) * 1000 / max(1, len(st["unique_cids"])), 3),
        }

    probe_stats = {}
    for row in probes:
        key = (row.get("remote_peer") or "", row.get("trigger") or "", row.get("result") or "")
        cur = probe_stats.setdefault(key, {"count": 0, "latencies": []})
        cur["count"] += 1
        if row.get("latency_ms") is not None:
            cur["latencies"].append(row["latency_ms"])
    probe_summary = [{
        "peer": key[0], "trigger": key[1], "result": key[2], "count": val["count"],
        "latency_p50_ms": pct(val["latencies"], 0.5),
        "latency_p90_ms": pct(val["latencies"], 0.9),
    } for key, val in sorted(probe_stats.items())]

    by_role = {}
    for role in ("metadata", "image"):
        vals = [h["after_event_ms"] for h in hits if h["role"] == role]
        fetch_vals = [h["after_fetch_start_ms"] for h in hits if h["role"] == role and h.get("after_fetch_start_ms") is not None]
        by_role[role] = {
            "hits": len(vals), "targets_hit": len({h["target_cid"] for h in hits if h["role"] == role}),
            "after_event_p50_ms": pct(vals, 0.5), "after_event_p90_ms": pct(vals, 0.9),
            "after_event_min_ms": min(vals) if vals else None,
            "after_fetch_start_p50_ms": pct(fetch_vals, 0.5),
            "after_fetch_start_min_ms": min(fetch_vals) if fetch_vals else None,
            "before_own_fetch": sum(1 for x in fetch_vals if x < 0),
        }
    earliest = {}
    for h in hits:
        key = (h["role"], h["target_cid"])
        if key not in earliest or h["want_ms"] < earliest[key]["want_ms"]:
            earliest[key] = h
    earliest_peer_wins = Counter(h["peer"] for h in earliest.values())
    earliest_by_role = {}
    for role in ("metadata", "image"):
        vals = [h["after_event_ms"] for (r, _), h in earliest.items() if r == role]
        earliest_by_role[role] = {
            "targets_hit": len(vals),
            "after_event_p50_ms": pct(vals, 0.5),
            "after_event_p90_ms": pct(vals, 0.9),
            "after_event_min_ms": min(vals) if vals else None,
        }

    return {
        "events": len(event_rows), "unique_metadata_events": len(first_event),
        "metadata_resolved": sum(1 for x in metadata.values() if x.get("image_cid")),
        "want_rows": len(want_rows), "peers": peer_scores,
        "hits": sorted(hits, key=lambda x: x["after_event_ms"]), "by_role": by_role,
        "earliest_by_role": earliest_by_role,
        "earliest_peer_wins": dict(earliest_peer_wins.most_common()),
        "probe_summary": probe_summary, "target_matches": len(target_matches),
        "cancel_after_want": {
            "count": len(cancel_delays), "p50_ms": pct(cancel_delays, 0.5),
            "p90_ms": pct(cancel_delays, 0.9), "min_ms": min(cancel_delays) if cancel_delays else None,
        },
        "target_counts": Counter(x["role"] for x in targets.values()),
    }


def main():
    if len(sys.argv) < 3:
        raise SystemExit("usage: analyze_wants.py events.jsonl wants.jsonl [out.json]")
    result = analyze(sys.argv[1], sys.argv[2])
    data = json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True)
    if len(sys.argv) > 3:
        with open(sys.argv[3], "w", encoding="utf-8") as f:
            f.write(data + "\n")
    else:
        print(data)


if __name__ == "__main__":
    main()
