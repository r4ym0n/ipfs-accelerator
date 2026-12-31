#!/usr/bin/env python3
"""Analyze R278 paired live transport-union events."""
import argparse
import json
import statistics
from collections import Counter
from pathlib import Path


def pct(rows, p):
    if not rows:
        return None
    rows = sorted(rows)
    at = min(len(rows) - 1, int((len(rows) - 1) * p / 100 + 0.5))
    return rows[at]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("events")
    args = parser.parse_args()
    races = []
    with open(args.events) as fh:
        for line in fh:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("kind") == "race":
                races.append(row)

    paired = []
    winners = Counter()
    for race in races:
        base = race.get("arms", {}).get("baseline", {})
        union = race.get("arms", {}).get("union", {})
        for name, arm in (("baseline", base), ("union", union)):
            for stage in ("metadata", "image"):
                task = arm.get(stage) or {}
                if task.get("root_peer"):
                    winners[name + ":" + stage + ":" + str(task.get("root_peer"))] += 1
        if base.get("status") == "ok" and union.get("status") == "ok":
            bblocks = (base.get("image") or {}).get("blocks") or 0
            ublocks = (union.get("image") or {}).get("blocks") or 0
            paired.append({
                "metadata_cid": race.get("metadata_cid"),
                "baseline_ready": base.get("ready_ms"),
                "union_ready": union.get("ready_ms"),
                "delta": union.get("ready_ms") - base.get("ready_ms"),
                "baseline_image_wall": base.get("image_wall_after_metadata_ms"),
                "union_image_wall": union.get("image_wall_after_metadata_ms"),
                "image_wall_delta": (union.get("image_wall_after_metadata_ms") or 0) - (base.get("image_wall_after_metadata_ms") or 0),
                "baseline_metadata_fetch": (base.get("metadata") or {}).get("fetch_ms"),
                "union_metadata_fetch": (union.get("metadata") or {}).get("fetch_ms"),
                "metadata_fetch_delta": ((union.get("metadata") or {}).get("fetch_ms") or 0) - ((base.get("metadata") or {}).get("fetch_ms") or 0),
                "baseline_image_fetch": (base.get("image") or {}).get("fetch_ms"),
                "union_image_fetch": (union.get("image") or {}).get("fetch_ms"),
                "image_fetch_delta": ((union.get("image") or {}).get("fetch_ms") or 0) - ((base.get("image") or {}).get("fetch_ms") or 0),
                "multi": max(bblocks, ublocks) > 1,
                "single_dagpb": max(bblocks, ublocks) == 1 and ((union.get("image_cid") or base.get("image_cid") or "").startswith("Qm") or (union.get("image_cid") or base.get("image_cid") or "").startswith("bafybei")),
                "image_blocks": max(bblocks, ublocks),
                "baseline_image_peer": (base.get("image") or {}).get("root_peer"),
                "union_image_peer": (union.get("image") or {}).get("root_peer"),
                "baseline_status": base.get("status"),
                "union_status": union.get("status"),
            })

    def summarize(rows):
        if not rows:
            return {"pairs": 0}
        deltas = [x["delta"] for x in rows]
        return {
            "pairs": len(rows),
            "union_faster": sum(x < 0 for x in deltas),
            "baseline_faster": sum(x > 0 for x in deltas),
            "equal": sum(x == 0 for x in deltas),
            "baseline_p50": statistics.median(x["baseline_ready"] for x in rows),
            "union_p50": statistics.median(x["union_ready"] for x in rows),
            "delta_p50": statistics.median(deltas),
            "baseline_p90": pct([x["baseline_ready"] for x in rows], 90),
            "union_p90": pct([x["union_ready"] for x in rows], 90),
            "delta_mean": statistics.mean(deltas),
            "baseline_metadata_fetch_p50": statistics.median(x["baseline_metadata_fetch"] for x in rows),
            "union_metadata_fetch_p50": statistics.median(x["union_metadata_fetch"] for x in rows),
            "baseline_metadata_fetch_p90": pct([x["baseline_metadata_fetch"] for x in rows], 90),
            "union_metadata_fetch_p90": pct([x["union_metadata_fetch"] for x in rows], 90),
            "metadata_fetch_delta_p50": statistics.median(x["metadata_fetch_delta"] for x in rows),
            "metadata_fetch_union_faster": sum(x["metadata_fetch_delta"] < 0 for x in rows),
            "metadata_fetch_baseline_faster": sum(x["metadata_fetch_delta"] > 0 for x in rows),
            "image_wall_delta_p50": statistics.median(x["image_wall_delta"] for x in rows),
            "image_wall_union_faster": sum(x["image_wall_delta"] < 0 for x in rows),
            "image_wall_baseline_faster": sum(x["image_wall_delta"] > 0 for x in rows),
            "baseline_image_fetch_p50": statistics.median(x["baseline_image_fetch"] for x in rows),
            "union_image_fetch_p50": statistics.median(x["union_image_fetch"] for x in rows),
            "baseline_image_fetch_p90": pct([x["baseline_image_fetch"] for x in rows], 90),
            "union_image_fetch_p90": pct([x["union_image_fetch"] for x in rows], 90),
            "baseline_image_fetch_p95": pct([x["baseline_image_fetch"] for x in rows], 95),
            "union_image_fetch_p95": pct([x["union_image_fetch"] for x in rows], 95),
            "image_fetch_delta_p50": statistics.median(x["image_fetch_delta"] for x in rows),
            "image_fetch_union_faster": sum(x["image_fetch_delta"] < 0 for x in rows),
            "image_fetch_baseline_faster": sum(x["image_fetch_delta"] > 0 for x in rows),
        }

    # Pair verified writeback cost by image CID when the two engine logs exist.
    # Fetch time is the gateway-critical retrieval interval; total bytes are an
    # approximation of network cost before loser cancellation finishes.
    multi_image_cids = set()
    for race in races:
        for arm in ("baseline", "union"):
            image = (race.get("arms", {}).get(arm, {}) or {}).get("image") or {}
            if image.get("cid") and (image.get("blocks") or 0) > 1:
                multi_image_cids.add(image["cid"])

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
                http_transfers = row.get("http_transfers") or {}
                bit_transfers = row.get("transfers") or {}
                row["http_bytes"] = sum((v.get("payload_bytes") or 0) for v in http_transfers.values() if isinstance(v, dict))
                row["bit_bytes"] = sum((v.get("bytes") or 0) for v in bit_transfers.values() if isinstance(v, dict))
                rows[row.get("cid")] = row
        return rows

    baseline_writeback = writeback_rows("baseline")
    union_writeback = writeback_rows("union")
    cost_pairs = []
    for c in sorted(multi_image_cids):
        base = baseline_writeback.get(c)
        union = union_writeback.get(c)
        if base and union and base.get("verified") and union.get("verified"):
            cost_pairs.append((c, base, union))

    def delta_metric(fn, rows=None):
        rows = cost_pairs if rows is None else rows
        if not rows:
            return None
        deltas = [fn(u) - fn(b) for c, b, u in rows]
        return {
            "pairs": len(deltas),
            "baseline_p50": statistics.median(fn(b) for c, b, u in rows),
            "union_p50": statistics.median(fn(u) for c, b, u in rows),
            "delta_p50": statistics.median(deltas),
            "delta_mean": statistics.mean(deltas),
            "union_lower": sum(x < 0 for x in deltas),
            "union_higher": sum(x > 0 for x in deltas),
        }

    large_cost_pairs = [(c, b, u) for c, b, u in cost_pairs if (u.get("verified_written") or 0) >= 1000000]

    size_cohorts = {}
    for threshold in (0, 300000, 600000, 1000000):
        cohort = [(b, u) for c, b, u in cost_pairs if (u.get("verified_written") or 0) >= threshold]
        if cohort:
            deltas = [(u.get("fetch_ms") or 0) - (b.get("fetch_ms") or 0) for b, u in cohort]
            size_cohorts[str(threshold)] = {
                "pairs": len(cohort),
                "delta_p50": statistics.median(deltas),
                "delta_mean": statistics.mean(deltas),
                "union_faster": sum(x < 0 for x in deltas),
                "baseline_faster": sum(x > 0 for x in deltas),
                "size_p50": statistics.median((u.get("verified_written") or 0) for b, u in cohort),
            }

    status_counts = {
        "baseline": dict(Counter((race.get("arms", {}).get("baseline", {}) or {}).get("status") for race in races)),
        "union": dict(Counter((race.get("arms", {}).get("union", {}) or {}).get("status") for race in races)),
    }
    out = {
        "events": args.events,
        "races": len(races),
        "status_counts": status_counts,
        "all": summarize(paired),
        "multi_block_images": summarize([x for x in paired if x["multi"]]),
        "single_dagpb_images": summarize([x for x in paired if x["single_dagpb"]]),
        "multi_size_cohorts": size_cohorts,
        "multi_writeback": {
            "fetch_ms": delta_metric(lambda x: x.get("fetch_ms") or 0),
            "http_bytes": delta_metric(lambda x: x.get("http_bytes") or 0),
            "bitswap_bytes": delta_metric(lambda x: x.get("bit_bytes") or 0),
            "total_bytes": delta_metric(lambda x: (x.get("http_bytes") or 0) + (x.get("bit_bytes") or 0)),
        },
        "large_writeback": {
            "fetch_ms": delta_metric(lambda x: x.get("fetch_ms") or 0, large_cost_pairs),
            "http_bytes": delta_metric(lambda x: x.get("http_bytes") or 0, large_cost_pairs),
            "bitswap_bytes": delta_metric(lambda x: x.get("bit_bytes") or 0, large_cost_pairs),
            "total_bytes": delta_metric(lambda x: (x.get("http_bytes") or 0) + (x.get("bit_bytes") or 0), large_cost_pairs),
        },
        "winner_counts": dict(sorted(winners.items())),
        "multi_rows": [x for x in paired if x["multi"]],
    }
    print(json.dumps(out, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
