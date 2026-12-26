#!/usr/bin/env python3
"""Analyze R264 paired baseline/dynamic live races."""
import json
from pathlib import Path
import sys
from statistics import mean, median


def pct(values, q):
    if not values:
        return None
    values = sorted(values)
    pos = (len(values) - 1) * q
    lo = int(pos)
    hi = min(len(values) - 1, lo + 1)
    frac = pos - lo
    return round(values[lo] * (1 - frac) + values[hi] * frac, 2)


def winner_counts(rows, phase):
    out = {}
    for race in rows:
        arm = race["arms"].get("dynamic", {})
        row = arm.get(phase) or {}
        peer = row.get("root_peer") or "none"
        out[peer] = out.get(peer, 0) + 1
    return dict(sorted(out.items(), key=lambda x: (-x[1], x[0])))


def peer_rows(final, arm):
    peers = ((final.get("final") or {}).get(arm) or {}).get("peers") or {}
    return peers.get("peers") or [], peers.get("bandwidth") or {}


def summarize_arm(rows, arm):
    total = len(rows)
    states = {}
    ready = []
    meta = []
    image = []
    for race in rows:
        row = race["arms"].get(arm) or {}
        states[row.get("status") or "missing"] = states.get(row.get("status") or "missing", 0) + 1
        if row.get("status") == "ok":
            ready.append(row["ready_ms"])
        if (row.get("metadata") or {}).get("http_status") == 200:
            meta.append(row.get("metadata_wall_ms") or 0)
        if (row.get("image") or {}).get("http_status") == 200:
            image.append(row.get("image_wall_after_metadata_ms") or 0)
    return {
        "total": total,
        "status": states,
        "ready_ok": len(ready),
        "success_within_ms": {str(limit): sum(x < limit for x in ready) for limit in (500, 1000, 3000, 5000)},
        "ready_p50": pct(ready, .5),
        "ready_p90": pct(ready, .9),
        "ready_p95": pct(ready, .95),
        "metadata_wall_p50": pct(meta, .5),
        "image_after_metadata_p50": pct(image, .5),
    }


def main(path):
    rows = []
    want_rows = []
    end = {}
    for line in open(path, encoding="utf-8"):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get("kind") == "race":
            rows.append(row)
        elif row.get("kind") == "wants":
            want_rows.append(row)
        elif row.get("kind") == "end":
            end = row
    paired = []
    for race in rows:
        b = race["arms"].get("baseline") or {}
        d = race["arms"].get("dynamic") or {}
        if b.get("status") == "ok" and d.get("status") == "ok":
            paired.append((d["ready_ms"] - b["ready_ms"], race["metadata_cid"], b["ready_ms"], d["ready_ms"]))
    dynamic_rescue = sum((race["arms"].get("baseline") or {}).get("status") != "ok" and (race["arms"].get("dynamic") or {}).get("status") == "ok" for race in rows)
    baseline_rescue = sum((race["arms"].get("baseline") or {}).get("status") == "ok" and (race["arms"].get("dynamic") or {}).get("status") != "ok" for race in rows)
    peer_cost = {}
    activation = {}
    for arm in ("baseline", "dynamic"):
        prow, bw = peer_rows(end, arm)
        peer_cost[arm] = {
            "bandwidth": bw,
            "peers": [{
                "peer": row.get("peer"), "dynamic": row.get("dynamic"), "observe_only": row.get("observe_only"),
                "verified_wins": row.get("verified_wins"), "dont_have": row.get("dont_have"),
                "inbound_wants": row.get("inbound_wants"), "dynamic_activations": row.get("dynamic_activations"),
                "cancels_sent": row.get("cancels_sent"),
            } for row in prow],
        }
        activation[arm] = sum(row.get("dynamic_activations") or 0 for row in prow)
    activation_deltas = []
    activation_yes = []
    activation_no = []
    dynamic_ids = {
        "12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx",
        "12D3KooWMWTgKkzWcQH3PkoWLii2Q69nFPQjBWVTHYxhYZ9ZT4qZ",
        "12D3KooWPWaqxqahnjb9vR57EixTZ3NaQTr1Y57qho9p1CZ57WM6",
    }
    meta_exact_before_response = 0
    image_exact_before_response = 0
    dynamic_signals = [x for row in want_rows if row.get("arm") == "dynamic" for x in row.get("signals") or []]
    for race in rows:
        d = race["arms"].get("dynamic") or {}
        before = d.get("dynamic_activations_before")
        after = d.get("dynamic_activations_after")
        activated = None
        if before is not None and after is not None:
            activated = max(0, after - before)
            activation_deltas.append(activated)
        delta = None
        b = race["arms"].get("baseline") or {}
        if b.get("status") == "ok" and d.get("status") == "ok":
            delta = d["ready_ms"] - b["ready_ms"]
        if activated:
            activation_yes.append(delta)
        elif activated == 0:
            activation_no.append(delta)
        start_ms = (d.get("start_t") or race.get("event_t") or 0) * 1000
        meta_done_ms = start_ms + (d.get("metadata_wall_ms") or 0)
        meta_hit = any(x.get("cid") == race.get("metadata_cid") and x.get("peer") in dynamic_ids and x.get("observed_ms", 0) <= meta_done_ms for x in dynamic_signals)
        image_done_ms = start_ms + (d.get("ready_ms") or 0)
        image_hit = any(x.get("cid") == d.get("image_cid") and x.get("peer") in dynamic_ids and x.get("observed_ms", 0) <= image_done_ms for x in dynamic_signals)
        meta_exact_before_response += bool(meta_hit)
        image_exact_before_response += bool(image_hit)
    order_deltas = {"dynamic_first": [], "dynamic_second": []}
    start_offsets = []
    for race in rows:
        b = race["arms"].get("baseline") or {}
        d = race["arms"].get("dynamic") or {}
        if b.get("start_t") and d.get("start_t"):
            start_offsets.append((d["start_t"] - b["start_t"]) * 1000)
        if b.get("status") == "ok" and d.get("status") == "ok" and race.get("submit_order"):
            key = "dynamic_first" if race["submit_order"][0] == "dynamic" else "dynamic_second"
            order_deltas[key].append(d["ready_ms"] - b["ready_ms"])
    deltas = [x[0] for x in paired]
    out = {
        "races": len(rows),
        "baseline": summarize_arm(rows, "baseline"),
        "dynamic": summarize_arm(rows, "dynamic"),
        "paired_both_ok": len(paired),
        "paired_delta_dynamic_minus_baseline_ms": {
            "p50": pct(deltas, .5), "mean": round(mean(deltas), 2) if deltas else None,
            "p10": pct(deltas, .1), "p90": pct(deltas, .9),
        },
        "dynamic_only_ok": dynamic_rescue,
        "baseline_only_ok": baseline_rescue,
        "metadata_winners_dynamic": winner_counts(rows, "metadata"),
        "image_winners_dynamic": winner_counts(rows, "image"),
        "dynamic_activations": activation,
        "activation_deltas": {
            "races_with_field": len(activation_deltas), "total": sum(activation_deltas),
            "races_with_activation": sum(x > 0 for x in activation_deltas),
        },
        "paired_delta_when_activation_ms": {
            "yes_p50": pct([x for x in activation_yes if x is not None], .5),
            "yes_n": sum(x is not None for x in activation_yes),
            "no_p50": pct([x for x in activation_no if x is not None], .5),
            "no_n": sum(x is not None for x in activation_no),
        },
        "dynamic_exact_want_before_response": {"metadata": meta_exact_before_response, "image": image_exact_before_response},
        "submit_order_delta_ms": {
            key: {"n": len(value), "p50": pct(value, .5), "mean": round(mean(value), 2) if value else None}
            for key, value in order_deltas.items()
        },
        "dynamic_start_minus_baseline_ms": {"p50": pct(start_offsets, .5), "mean": round(mean(start_offsets), 2) if start_offsets else None},
        "peer_cost": peer_cost,
    }
    print(json.dumps(out, indent=2, sort_keys=True))
    return out


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("runs/r264/live/events.jsonl")
    result = main(target)
    if len(sys.argv) > 2:
        Path(sys.argv[2]).write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
