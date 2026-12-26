#!/usr/bin/env python3
"""Analyze R277 pump board/new direct-image visibility against PumpDev."""
import argparse
import json
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")
sys.path.insert(0, ROOT + "/research/rounds/r275")

from fetchd_core import cid_identity_key, split_ipfs_ref  # noqa: E402
from analyze_image_lead import dist  # noqa: E402


def load_jsonl(path):
    with open(path, encoding="utf-8") as src:
        return [json.loads(line) for line in src if line.strip()]


def image_identity(ref):
    cid, path = split_ipfs_ref(ref or "")
    if not cid or path:
        return ""
    return cid_identity_key(cid)


def analyze(board_path, union_path, warmup=60):
    board_rows = load_jsonl(board_path)
    union_rows = load_jsonl(union_path)
    start = next((r for r in board_rows if r.get("event") == "start"), {})
    union_start = next((r for r in union_rows if r.get("event") == "start"), {})
    union_end = next((r for r in union_rows if r.get("event") == "end"), {})
    board_end = next((r for r in reversed(board_rows) if r.get("event") == "end"), {})
    if not board_end:
        board_end = next((r for r in reversed(board_rows) if r.get("type") == "board_poll" and r.get("mono_ns")), {})
    board_start_ns = start.get("mono_ns") or 0
    start_ns = max(board_start_ns + warmup * 1e9 if board_start_ns else 0,
                   union_start.get("mono_ns") or 0)
    end_values = [x for x in (union_end.get("mono_ns") or 0, board_end.get("mono_ns") or 0) if x]
    end_ns = min(end_values) if end_values else 0

    board = {}
    polls = []
    for row in board_rows:
        if row.get("type") == "board_poll":
            polls.append(row)
        if row.get("type") != "board_coin" or not row.get("mint"):
            continue
        mono = row.get("mono_ns") or 0
        if mono < start_ns or (end_ns and mono > end_ns):
            continue
        board.setdefault(row["mint"], row)

    pump = {}
    accelerated = {}
    expected_images = {}
    for row in union_rows:
        mono = row.get("mono_ns") or 0
        if row.get("type") == "observation":
            if mono < start_ns or (end_ns and mono > end_ns):
                continue
            if row.get("source") == "pumpdev" and row.get("mint"):
                pump.setdefault(row["mint"], row)
        elif row.get("type") == "image_cid" and row.get("mint"):
            identity = image_identity(row.get("image") or "")
            if identity:
                expected_images.setdefault(row["mint"], set()).add(identity)
            if (row.get("arm") == "accelerated" and row.get("validated")
                    and row.get("validated_mono_ns")):
                accelerated.setdefault(row["mint"], row)

    rows = []
    for mint in sorted(set(pump) & set(board), key=lambda x: pump[x]["mono_ns"]):
        board_row = board[mint]
        pump_row = pump[mint]
        acc = accelerated.get(mint) or {}
        board_identity = image_identity(board_row.get("image_uri") or "")
        expected = expected_images.get(mint) or set()
        row = {
            "mint": mint,
            "board_before_pumpdev_ms": round((pump_row["mono_ns"] - board_row["mono_ns"]) / 1e6, 3),
            "pumpdev_after_created_ms": round(pump_row.get("time_ms", 0) - (board_row.get("created_timestamp") or 0), 3),
            "board_after_created_ms": round(board_row.get("time_ms", 0) - (board_row.get("created_timestamp") or 0), 3),
            "image_identity_present": bool(board_identity),
            "image_correct": bool(board_identity and board_identity in expected) if expected else None,
        }
        if acc:
            row["board_before_accelerated_validated_ms"] = round(
                (acc["validated_mono_ns"] - board_row["mono_ns"]) / 1e6, 3)
        rows.append(row)

    def values(name):
        return [r[name] for r in rows if isinstance(r.get(name), (int, float))]

    versions = []
    last = None
    for row in polls:
        version = (row.get("version"), row.get("as_of_ms"))
        if last is not None and version != last:
            versions.append(row)
        last = version
    intervals = []
    for i in range(1, len(versions)):
        intervals.append((versions[i]["mono_ns"] - versions[i - 1]["mono_ns"]) / 1e6)
    correctness = [r["image_correct"] for r in rows if r["image_correct"] is not None]
    summary = {
        "board_input": os.path.abspath(board_path),
        "union_input": os.path.abspath(union_path),
        "warmup_seconds": warmup,
        "pumpdev_unique_mints_in_overlap": len(pump),
        "board_unique_mints_in_overlap": len(board),
        "board_coverage_of_pumpdev": {
            "count": len(set(pump) & set(board)), "denominator": len(pump),
            "ratio": round(len(set(pump) & set(board)) / len(pump), 4) if pump else None,
        },
        "image_identity_present": sum(1 for r in rows if r["image_identity_present"]),
        "image_correct": {
            "count": sum(1 for x in correctness if x), "denominator": len(correctness),
            "ratio": round(sum(1 for x in correctness if x) / len(correctness), 4) if correctness else None,
        },
        "board_before_pumpdev": {
            "count": sum(1 for r in rows if r["board_before_pumpdev_ms"] > 0),
            "at_least_500ms": sum(1 for r in rows if r["board_before_pumpdev_ms"] >= 500),
            "denominator": len(rows),
        },
        "board_before_accelerated_validated": {
            "count": sum(1 for r in rows if r.get("board_before_accelerated_validated_ms", 0) > 0),
            "at_least_500ms": sum(1 for r in rows if r.get("board_before_accelerated_validated_ms", 0) >= 500),
            "denominator": sum(1 for r in rows if "board_before_accelerated_validated_ms" in r),
        },
        "timing": {
            "board_before_pumpdev_ms": dist(values("board_before_pumpdev_ms")),
            "board_before_accelerated_validated_ms": dist(values("board_before_accelerated_validated_ms")),
            "pumpdev_after_created_ms": dist(values("pumpdev_after_created_ms")),
            "board_after_created_ms": dist(values("board_after_created_ms")),
            "board_version_interval_ms": dist(intervals),
        },
        "board_poll": {
            "rows": len(polls),
            "errors": sum(1 for r in polls if r.get("error")),
            "version_changes": len(versions),
        },
    }
    return summary, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("board_input")
    parser.add_argument("union_input")
    parser.add_argument("--out", required=True)
    parser.add_argument("--rows-out", default="")
    parser.add_argument("--warmup", type=float, default=60)
    args = parser.parse_args()
    summary, rows = analyze(args.board_input, args.union_input, args.warmup)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as out:
        json.dump(summary, out, indent=2, sort_keys=True)
        out.write("\n")
    if args.rows_out:
        with open(args.rows_out, "w", encoding="utf-8") as out:
            for row in rows:
                out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    print(json.dumps({"coverage": summary["board_coverage_of_pumpdev"],
                      "before_pumpdev": summary["board_before_pumpdev"],
                      "correct": summary["image_correct"]}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
