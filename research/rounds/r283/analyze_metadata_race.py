#!/usr/bin/env python3
"""Analyze R283 paired live metadata readd+CAR fallback races."""
import argparse
import json
import statistics
from pathlib import Path


def pct(rows, p):
    if not rows:
        return None
    rows = sorted(rows)
    return rows[min(len(rows) - 1, int((len(rows) - 1) * p / 100 + 0.5))]


def med(rows):
    return statistics.median(rows) if rows else None


def mean(rows):
    return statistics.mean(rows) if rows else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("events")
    args = parser.parse_args()
    races = []
    metadata_cids = set()
    with open(args.events) as fh:
        for line in fh:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("kind") == "race":
                races.append(row)
                metadata_cids.add(row.get("metadata_cid") or "")

    def cohort(rows):
        meta_base, meta_union, meta_delta = [], [], []
        ready_base, ready_union, ready_delta = [], [], []
        winners = {}
        for race in rows:
            base, union = race["arms"]["baseline"], race["arms"]["union"]
            for arm_name, arm in (("baseline", base), ("union", union)):
                peer = (arm.get("metadata") or {}).get("root_peer")
                if peer:
                    winners[arm_name + ":" + peer] = winners.get(arm_name + ":" + peer, 0) + 1
            bm, um = (base.get("metadata") or {}).get("fetch_ms"), (union.get("metadata") or {}).get("fetch_ms")
            if isinstance(bm, (int, float)) and isinstance(um, (int, float)):
                meta_base.append(bm), meta_union.append(um), meta_delta.append(um - bm)
            if base.get("status") == "ok" and union.get("status") == "ok":
                ready_base.append(base["ready_ms"]), ready_union.append(union["ready_ms"]), ready_delta.append(union["ready_ms"] - base["ready_ms"])
        return {
            "races": len(rows),
            "metadata_p50": [med(meta_base), med(meta_union)],
            "metadata_p90": [pct(meta_base, 90), pct(meta_union, 90)],
            "metadata_delta_p50": med(meta_delta), "metadata_delta_mean": mean(meta_delta),
            "metadata_union_faster": sum(x < 0 for x in meta_delta), "metadata_baseline_faster": sum(x > 0 for x in meta_delta),
            "ready_p50": [med(ready_base), med(ready_union)],
            "ready_p90": [pct(ready_base, 90), pct(ready_union, 90)],
            "ready_delta_p50": med(ready_delta), "ready_delta_mean": mean(ready_delta),
            "winners": dict(sorted(winners.items())),
        }

    qm = [x for x in races if (x.get("metadata_cid") or "").startswith("Qm")]
    raw = [x for x in races if (x.get("metadata_cid") or "").startswith("bafk")]

    def writeback_rows(arm):
        path = Path(args.events).parent / arm / "engine.log"
        rows = {}
        if not path.exists():
            return rows
        with path.open() as fh:
            for line in fh:
                if "bitswap_writeback" not in line:
                    continue
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if row.get("cid") not in metadata_cids or not row.get("verified"):
                    continue
                transfers = row.get("http_transfers") or {}
                rows[row["cid"]] = {
                    "bytes": sum((x.get("payload_bytes") or 0) for x in transfers.values() if isinstance(x, dict)),
                    "requests": sum((x.get("requests") or 0) for x in transfers.values() if isinstance(x, dict)),
                }
        return rows

    base_wb, union_wb = writeback_rows("baseline"), writeback_rows("union")
    common = sorted(set(base_wb) & set(union_wb) & {x for x in metadata_cids if x.startswith("Qm")})
    byte_delta = [union_wb[c]["bytes"] - base_wb[c]["bytes"] for c in common]
    cost = {
        "pairs": len(common),
        "baseline_bytes_p50": med([base_wb[c]["bytes"] for c in common]),
        "union_bytes_p50": med([union_wb[c]["bytes"] for c in common]),
        "delta_p50": med(byte_delta), "delta_mean": mean(byte_delta),
        "baseline_requests_mean": mean([base_wb[c]["requests"] for c in common]),
        "union_requests_mean": mean([union_wb[c]["requests"] for c in common]),
    }
    print(json.dumps({"events": args.events, "all": cohort(races), "dagpb_metadata": cohort(qm), "raw_metadata_control": cohort(raw), "dagpb_http_cost": cost}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
