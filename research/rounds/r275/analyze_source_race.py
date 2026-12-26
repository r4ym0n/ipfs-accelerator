#!/usr/bin/env python3
"""Analyze R275 same-window Solana intake source observations.

Pairwise lead is reported as positive milliseconds when the first-named source is
earlier: lead_ms = later_source_mono - earlier_source_mono. The reference
denominator is the union of processed/launchpad sources, excluding speculative
pre-execution-only noise.
"""
import argparse
import json
import math
import os
from collections import Counter, defaultdict

REFERENCE_SOURCES = {
    "pumpdev",
    "solana-logs-public",
    "helius-logs",
    "helius-grpc",
    "helius-tx-processed",
}
PRE_SOURCES = {"helius-preprocessed", "helius-preconf"}


def percentile(values, pct):
    values = sorted(values)
    if not values:
        return None
    if len(values) == 1:
        return values[0]
    pos = (len(values) - 1) * pct / 100
    low = math.floor(pos)
    high = math.ceil(pos)
    if low == high:
        return values[low]
    return values[low] + (values[high] - values[low]) * (pos - low)


def stats(values):
    if not values:
        return {"count": 0}
    return {
        "count": len(values),
        "mean": round(sum(values) / len(values), 3),
        "p10": round(percentile(values, 10), 3),
        "p50": round(percentile(values, 50), 3),
        "p90": round(percentile(values, 90), 3),
    }


def read_rows(path):
    with open(path, encoding="utf-8") as inp:
        for line in inp:
            line = line.strip()
            if line:
                try:
                    yield json.loads(line)
                except ValueError:
                    continue


def is_ipfs_uri(uri):
    return uri.startswith("ipfs://") or "/ipfs/" in uri


def analyze(path, ipfs_only=False):
    observations = []
    frames = []
    source_events = []
    for row in read_rows(path):
        if row.get("type") == "observation" and row.get("key"):
            if not ipfs_only or is_ipfs_uri(str(row.get("uri") or "")):
                observations.append(row)
        elif row.get("type") == "frame":
            frames.append(row)
        elif row.get("type") == "source_event":
            source_events.append(row)

    earliest = defaultdict(dict)
    counts = Counter()
    duplicate_counts = Counter()
    extraction_counts = Counter()
    for row in observations:
        source = row["source"]
        key = row["key"]
        counts[source] += 1
        extraction_counts[source + ":" + row.get("extraction", "")] += 1
        if key in earliest[source]:
            duplicate_counts[source] += 1
        if key not in earliest[source] or row.get("mono_ns", 0) < earliest[source][key].get("mono_ns", 0):
            earliest[source][key] = row

    all_keys = set()
    reference_keys = set()
    pre_keys = set()
    for source, rows in earliest.items():
        keys = set(rows)
        all_keys |= keys
        if source in REFERENCE_SOURCES:
            reference_keys |= keys
        if source in PRE_SOURCES:
            pre_keys |= keys

    sources = sorted(earliest)
    coverage = {}
    denominator = reference_keys or all_keys
    for source in sources:
        keys = set(earliest[source])
        coverage[source] = {
            "observations": counts[source],
            "unique_keys": len(keys),
            "duplicate_observations": duplicate_counts[source],
            "reference_covered": len(keys & reference_keys),
            "reference_coverage": round(len(keys & reference_keys) / len(denominator), 6) if denominator else 0,
            "pre_only_keys": len(keys & pre_keys - reference_keys) if source in PRE_SOURCES else 0,
        }

    first_counts = Counter()
    first_reference_counts = Counter()
    for key in all_keys:
        best = None
        for source in sources:
            row = earliest[source].get(key)
            if row and (best is None or row["mono_ns"] < best[1]):
                best = (source, row["mono_ns"])
        if best:
            first_counts[best[0]] += 1
            if key in reference_keys:
                first_reference_counts[best[0]] += 1

    pairwise = {}
    for left in sources:
        for right in sources:
            if left >= right:
                continue
            shared = sorted(set(earliest[left]) & set(earliest[right]))
            leads = []
            left_first = right_first = ties = 0
            for key in shared:
                delta_ms = (earliest[right][key]["mono_ns"] - earliest[left][key]["mono_ns"]) / 1e6
                leads.append(delta_ms)
                if delta_ms > 0.5:
                    left_first += 1
                elif delta_ms < -0.5:
                    right_first += 1
                else:
                    ties += 1
            pairwise[left + "_vs_" + right] = dict(
                stats(leads),
                matched=len(shared),
                positive_lead_ms_means_left_earlier=True,
                left_first=left_first,
                right_first=right_first,
                ties_within_0_5ms=ties,
            )

    frame_counts = Counter(row["source"] for row in frames)
    frame_bytes = Counter()
    frame_parse = Counter()
    frame_unique = defaultdict(set)
    for row in frames:
        source = row["source"]
        frame_bytes[source] += int(row.get("tx_bytes") or 0)
        frame_parse[source + ":" + row.get("parse_status", "")] += 1
        if row.get("signature"):
            frame_unique[source].add(row["signature"])

    costs = {}
    stream_latest = {}
    for row in source_events:
        if row.get("event") in ("stream_progress", "budget_stop") and row.get("stream_bytes") is not None:
            source = row.get("source")
            if row.get("stream_bytes", 0) >= stream_latest.get(source, {}).get("stream_bytes", 0):
                stream_latest[source] = row
    for source, row in stream_latest.items():
        costs[source] = {
            "model": "LaserStream WebSocket: 2 credits per 0.1 MiB uncompressed streamed data (20/MiB)",
            "stream_messages": row.get("stream_messages", 0),
            "stream_bytes": row.get("stream_bytes", 0),
            "estimated_credits": round(row.get("stream_bytes", 0) * 20 / (1024 * 1024), 3),
            "note": "client-side uncompressed payload estimate; use dashboard as billing authority",
        }
    preprocessed_frames = [row for row in frames if row.get("source") == "helius-preprocessed"]
    if preprocessed_frames:
        costs["helius-preprocessed"] = {
            "model": "0.1 credits per delivered transaction message",
            "messages": len(preprocessed_frames),
            "estimated_credits": round(len(preprocessed_frames) * 0.1, 3),
        }
    preconf_frames = [row for row in frames if row.get("source") == "helius-preconf"]
    if preconf_frames:
        slots = Counter(int(row.get("slot") or 0) for row in preconf_frames)
        credits = sum(max(300, 10 * count) for count in slots.values())
        costs["helius-preconf"] = {
            "model": "per covered slot max(300, 10 * delivered transaction messages)",
            "messages": len(preconf_frames),
            "covered_slots_with_messages": len(slots),
            "estimated_credits": credits,
            "note": "client-side estimate from delivered frames; use dashboard as billing authority",
        }

    event_counts = Counter(row["source"] + ":" + row.get("event", "") for row in source_events)
    return {
        "input": os.path.abspath(path),
        "ipfs_only": ipfs_only,
        "denominators": {
            "all_keys": len(all_keys),
            "reference_keys": len(reference_keys),
            "pre_execution_keys": len(pre_keys),
            "pre_execution_only_keys": len(pre_keys - reference_keys),
        },
        "coverage": coverage,
        "first_source_all_keys": dict(first_counts),
        "first_source_reference_keys": dict(first_reference_counts),
        "pairwise": pairwise,
        "frames": {
            "counts": dict(frame_counts),
            "unique_signatures": {k: len(v) for k, v in frame_unique.items()},
            "tx_bytes": dict(frame_bytes),
            "parse_status": dict(frame_parse),
        },
        "estimated_costs": costs,
        "source_events": dict(event_counts),
        "extraction": dict(extraction_counts),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input")
    parser.add_argument("--out", required=True)
    parser.add_argument("--ipfs-only", action="store_true")
    args = parser.parse_args()
    result = analyze(args.input, ipfs_only=args.ipfs_only)
    parent = os.path.dirname(args.out)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as out:
        json.dump(result, out, indent=2, sort_keys=True)
        out.write("\n")
    print(json.dumps({
        "reference_keys": result["denominators"]["reference_keys"],
        "coverage": {k: v["reference_covered"] for k, v in result["coverage"].items()},
        "first_reference": result["first_source_reference_keys"],
        "estimated_costs": result["estimated_costs"],
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
