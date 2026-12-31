#!/usr/bin/env python3
"""Analyze R283 concurrent fresh-metadata gateway probes."""
import argparse
import collections
import json
import statistics


def pct(rows, p):
    if not rows:
        return None
    rows = sorted(rows)
    return rows[min(len(rows) - 1, int((len(rows) - 1) * p / 100 + 0.5))]


def med(rows):
    return statistics.median(rows) if rows else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("events")
    args = parser.parse_args()
    probes = []
    with open(args.events) as fh:
        for line in fh:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("kind") == "probe":
                probes.append(row)

    lanes = sorted({row["lane"] for probe in probes for row in probe.get("rows", [])})
    lane_out = {}
    for lane in lanes:
        values, sizes, statuses = [], [], collections.Counter()
        for probe in probes:
            row = next((x for x in probe["rows"] if x["lane"] == lane), {})
            statuses[str(row.get("status") or row.get("error"))] += 1
            if row.get("status") == 200:
                values.append(row["ms"])
                sizes.append(row.get("bytes") or 0)
        lane_out[lane] = {
            "statuses": dict(statuses), "p50": med(values), "p90": pct(values, 90),
            "bytes_p50": med(sizes),
        }

    def pair(left, right):
        deltas, wins = [], collections.Counter()
        for probe in probes:
            rows = {x["lane"]: x for x in probe["rows"]}
            a, b = rows.get(left, {}), rows.get(right, {})
            if a.get("status") == 200 and b.get("status") == 200:
                delta = b["ms"] - a["ms"]
                deltas.append(delta)
                wins[right if delta < 0 else left if delta > 0 else "tie"] += 1
        return {
            "pairs": len(deltas), "delta_p50": med(deltas),
            "delta_mean": statistics.mean(deltas) if deltas else None,
            "wins": dict(wins),
        }

    car_plain_min = []
    car_plain_delta = []
    plain_win_improvements = []
    for probe in probes:
        rows = {x["lane"]: x for x in probe["rows"]}
        car, plain = rows.get("filebase-car", {}), rows.get("filebase-plain", {})
        if car.get("status") == 200 and plain.get("status") == 200:
            best = min(car["ms"], plain["ms"])
            car_plain_min.append(best)
            delta = best - car["ms"]
            car_plain_delta.append(delta)
            if delta < 0:
                plain_win_improvements.append(-delta)

    out = {
        "probes": len(probes),
        "lanes": lane_out,
        "rawblock_minus_car": pair("filebase-car", "filebase-rawblock"),
        "plain_minus_car": pair("filebase-car", "filebase-plain"),
        "hypothetical_min_plain_car": {
            "p50": med(car_plain_min), "p90": pct(car_plain_min, 90),
            "delta_p50": med(car_plain_delta),
            "delta_mean": statistics.mean(car_plain_delta) if car_plain_delta else None,
            "improved": sum(x < 0 for x in car_plain_delta),
            "plain_win_improvement_p50": med(plain_win_improvements),
        },
    }
    print(json.dumps(out, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
