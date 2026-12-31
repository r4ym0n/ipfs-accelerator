#!/usr/bin/env python3
"""Build the compact committed R258 result summary from local runs/r258 data."""
import json
import math
import sys
from collections import Counter
from pathlib import Path
from statistics import mean, median

ROOT = Path(__file__).resolve().parents[3]
RUNS = ROOT / "runs" / "r258"
OUT = ROOT / "docs" / "results" / "r258-summary.json"


def percentile(values, ratio):
    if not values:
        return None
    values = sorted(values)
    return values[min(len(values) - 1, math.ceil(ratio * len(values)) - 1)]


def read_jsonl(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.open() if line.strip()]




def content_key(result):
    if not isinstance(result, dict):
        return None
    keys = tuple((key, result.get(key)) for key in ("meta_sha", "image_sha", "sha") if result.get(key))
    return keys or None

def paired(rows, scenario):
    result = {"scenario": scenario, "tested": len(rows)}
    for arm in ("A", "B"):
        good = [row[arm] for row in rows if "error" not in row.get(arm, {})]
        times = sorted(float(row["ms"]) for row in good)
        result[arm] = {
            "ok": len(good),
            "success_pct": round(100 * len(good) / len(rows), 2) if rows else 0,
            "p50_ms": round(median(times), 2) if times else None,
            "p95_ms": round(percentile(times, .95), 2) if times else None,
            "p99_ms": round(percentile(times, .99), 2) if times else None,
            "within_500ms": sum(item <= 500 for item in times),
            "within_1s": sum(item <= 1000 for item in times),
            "within_3s": sum(item <= 3000 for item in times),
            "within_5s": sum(item <= 5000 for item in times),
            "errors": dict(Counter(str(row[arm].get("error")) for row in rows if "error" in row.get(arm, {}))),
        }
    deltas = []
    wins = {"a_wins": 0, "b_wins": 0, "ties": 0}
    sha_mismatch = 0
    for row in rows:
        if "error" in row.get("A", {}) or "error" in row.get("B", {}):
            continue
        key_a = content_key(row["A"])
        key_b = content_key(row["B"])
        if key_a is None or key_b is None or key_a != key_b:
            sha_mismatch += 1
            continue
        delta = float(row["A"]["ms"]) - float(row["B"]["ms"])
        deltas.append(delta)
        if abs(delta) <= 2:
            wins["ties"] += 1
        elif delta > 0:
            wins["b_wins"] += 1
        else:
            wins["a_wins"] += 1
    result["paired"] = {
        **wins,
        "both_ok": len(deltas),
        "sha_mismatch": sha_mismatch,
        "b_saved_p50_ms": round(median(deltas), 2) if deltas else None,
        "b_saved_mean_ms": round(mean(deltas), 2) if deltas else None,
    }
    result["b_winners"] = dict(Counter(str(row["B"].get(key)) for row in rows for key in ("winner", "meta_winner", "image_winner") if row.get("B", {}).get(key)))
    result["b_flights"] = dict(Counter(str(row["B"].get(key)) for row in rows for key in ("flight", "meta_flight", "image_flight") if row.get("B", {}).get(key)))
    return result


def historical(run_names, scenario):
    rows = []
    per_run = {}
    for run in run_names:
        name = "hot-image.jsonl" if scenario == "hot_image" else f"historical-{scenario}.jsonl"
        part = read_jsonl(RUNS / run / name)
        if part:
            rows.extend(part)
            per_run[run] = paired(part, scenario)["paired"]
    result = paired(rows, scenario)
    result["runs"] = per_run
    return result


def live_rows(run_names):
    rows = []
    per_run = {}
    for run in run_names:
        part = [row for row in read_jsonl(RUNS / run / "live.jsonl") if row.get("event") == "ab_pair"]
        if part:
            rows.extend(part)
            per_run[run] = paired(part, "live_chain")
    return rows, per_run


def cost(run, scenario):
    path = RUNS / run / "summary.json"
    if not path.exists():
        return None
    data = json.load(path.open()).get("historical", {})
    row = data.get(scenario)
    if not row:
        return None
    out = row.get("cost", {})
    payload = row.get("summary", {}).get("A", {}).get("payload_bytes")
    if payload:
        for arm in ("A", "B"):
            ingress = out.get(arm, {}).get("bitswap_data_in_bytes")
            if ingress is not None:
                out[arm]["bitswap_in_per_payload_byte"] = round(ingress / payload, 3)
    out["quiet"] = row.get("quiet")
    return out


def main():
    batch4_runs = sys.argv[1].split(",") if len(sys.argv) > 1 else ["full", "full2", "full3", "full4", "full5"]
    scenarios = ["meta", "steady_meta", "image", "chain", "hot_image"]
    result = {
        "historical_batch4": {scenario: historical(batch4_runs, scenario) for scenario in scenarios},
        "historical_batch1": {scenario: historical(["batch1"], scenario) for scenario in scenarios},
    }
    rows, per_run = live_rows(["full", "live2"])
    live = paired(rows, "live_chain")
    live["runs"] = per_run
    live["unique_meta_cids"] = len({row.get("cid") for row in rows})
    live["unique_image_sha256"] = len({row.get("B", {}).get("image_sha") for row in rows})
    result["live"] = live
    result["cost_reference_run"] = "full5"
    result["cost"] = {scenario: cost("full5", scenario) for scenario in scenarios}
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(OUT)


if __name__ == "__main__":
    main()
