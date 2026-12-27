#!/usr/bin/env python3
"""Analyze R281 fresh-metadata public gateway probe rows."""
import json
import statistics
import sys
from collections import Counter, defaultdict


def pct(rows, p):
    if not rows:
        return None
    rows = sorted(rows)
    return rows[min(len(rows) - 1, int((len(rows) - 1) * p / 100 + 0.5))]


def main(path):
    probes = []
    events = {}
    for line in open(path):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get("kind") == "event":
            events[row.get("metadata_cid")] = row
        elif row.get("kind") == "probe":
            probes.append(row)

    lanes = defaultdict(list)
    lane_totals = Counter()
    winners = Counter()
    pairs = defaultdict(list)
    for probe in probes:
        by_lane = {row.get("lane"): row for row in probe.get("rows", [])}
        for lane, row in by_lane.items():
            lane_totals[lane] += 1
            if row.get("status") == 200 and not row.get("error"):
                lanes[lane].append(row.get("ms"))
        winner = probe.get("winner") or {}
        if winner.get("lane"):
            winners[winner["lane"]] += 1
        for a, b in (("filebase-car", "filebase-plain"), ("filebase-car", "ipfsio-car"), ("filebase-car", "ipfsio-plain"), ("filebase-car", "pump-plain")):
            x, y = by_lane.get(a) or {}, by_lane.get(b) or {}
            if x.get("status") == 200 and y.get("status") == 200 and not x.get("error") and not y.get("error"):
                pairs[a + "_minus_" + b].append((x.get("ms"), y.get("ms"), x.get("ms") - y.get("ms")))

    lane_summary = {}
    for lane in sorted(lane_totals):
        rows = lanes.get(lane, [])
        lane_summary[lane] = {"total": lane_totals[lane], "ok": len(rows), "p50": statistics.median(rows) if rows else None, "p90": pct(rows, 90), "mean": round(statistics.mean(rows), 2) if rows else None}
    pair_summary = {}
    for name, rows in sorted(pairs.items()):
        deltas = [x[2] for x in rows]
        pair_summary[name] = {"pairs": len(rows), "left_p50": statistics.median(x[0] for x in rows), "right_p50": statistics.median(x[1] for x in rows), "delta_p50": statistics.median(deltas), "right_faster": sum(x > 0 for x in deltas), "left_faster": sum(x < 0 for x in deltas)}
    out = {
        "events": len(events),
        "probes": len(probes),
        "lane_success": lane_summary,
        "winner_counts": dict(sorted(winners.items())),
        "pair_comparisons": pair_summary,
    }
    print(json.dumps(out, indent=2, sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "runs/r281/metadata-gateway-probe.jsonl")
