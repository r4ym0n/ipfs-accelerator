#!/usr/bin/env python3
"""Analyze R271 production-shaped warm-HTTP paired live races."""
import contextlib
import io
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "research/rounds/r264"))

import analyze as r264_analyze  # noqa: E402


def read_jsonl(path):
    for line in open(path, encoding="utf-8"):
        try:
            yield json.loads(line)
        except ValueError:
            continue


def http_cost(log_path):
    out = {
        "flights": 0,
        "verified_flights": 0,
        "verified_written_bytes": 0,
        "http_requests": 0,
        "http_payload_bytes": 0,
        "http_winner_payload_bytes": 0,
        "http_loser_payload_bytes": 0,
        "zero_payload_requests": 0,
        "lanes": {},
        "winners": {},
    }
    if not Path(log_path).exists():
        return out
    for row in read_jsonl(log_path):
        if row.get("msg") != "bitswap_writeback":
            continue
        out["flights"] += 1
        if row.get("verified") and row.get("write_ok"):
            out["verified_flights"] += 1
            out["verified_written_bytes"] += row.get("verified_written") or 0
        winner = row.get("peer") or "none"
        out["winners"][winner] = out["winners"].get(winner, 0) + 1
        winner_lane = winner.removeprefix("http:")
        for lane, transfer in (row.get("http_transfers") or {}).items():
            requests = transfer.get("requests") or 0
            payload = transfer.get("payload_bytes") or 0
            out["http_requests"] += requests
            out["http_payload_bytes"] += payload
            if lane == winner_lane:
                out["http_winner_payload_bytes"] += payload
            else:
                out["http_loser_payload_bytes"] += payload
            if requests and payload == 0:
                out["zero_payload_requests"] += requests
            agg = out["lanes"].setdefault(lane, {"requests": 0, "payload_bytes": 0, "winner_payload_bytes": 0, "loser_payload_bytes": 0})
            agg["requests"] += requests
            agg["payload_bytes"] += payload
            if lane == winner_lane:
                agg["winner_payload_bytes"] += payload
            else:
                agg["loser_payload_bytes"] += payload
    verified = out["verified_written_bytes"]
    pinata_payload = sum(row["payload_bytes"] for lane, row in out["lanes"].items() if lane.startswith("fallback-1-"))
    out["http_payload_bytes_filebase_only"] = out["http_payload_bytes"] - pinata_payload
    out["http_payload_per_verified_byte"] = round(out["http_payload_bytes"] / verified, 4) if verified else None
    out["http_payload_per_verified_byte_filebase_only"] = round(out["http_payload_bytes_filebase_only"] / verified, 4) if verified else None
    out["lanes"] = dict(sorted(out["lanes"].items(), key=lambda item: (-item[1]["payload_bytes"], item[0])))
    out["winners"] = dict(sorted(out["winners"].items(), key=lambda item: (-item[1], item[0])))
    return out


DYNAMIC_PEER_IDS = {
    "12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx",
    "12D3KooWMWTgKkzWcQH3PkoWLii2Q69nFPQjBWVTHYxhYZ9ZT4qZ",
    "12D3KooWPWaqxqahnjb9vR57EixTZ3NaQTr1Y57qho9p1CZ57WM6",
}


def dynamic_transport_rescues(rows):
    out = []
    for race in rows:
        baseline = race["arms"].get("baseline") or {}
        dynamic = race["arms"].get("dynamic") or {}
        if baseline.get("status") == "ok" or dynamic.get("status") != "ok":
            continue
        phase = None
        peer = None
        if baseline.get("status") == "metadata_failed":
            phase = "metadata"
        elif (baseline.get("metadata") or {}).get("http_status") == 200:
            phase = "image"
        if phase:
            peer = ((dynamic.get(phase) or {}).get("root_peer") or "")
        if peer in DYNAMIC_PEER_IDS:
            out.append({
                "metadata_cid": race.get("metadata_cid"),
                "phase": phase,
                "peer": peer,
                "baseline_status": baseline.get("status"),
                "dynamic_ready_ms": dynamic.get("ready_ms"),
            })
    return out


def winner_timing(rows):
    out = {}
    for race in rows:
        for arm in ("baseline", "dynamic"):
            result = race["arms"].get(arm) or {}
            for phase in ("metadata", "image"):
                row = result.get(phase) or {}
                if row.get("http_status") != 200:
                    continue
                peer = row.get("root_peer") or "none"
                key = (arm, phase, peer)
                agg = out.setdefault(key, {"n": 0, "fetch_ms": [], "total_ms": []})
                agg["n"] += 1
                agg["fetch_ms"].append(row.get("fetch_ms") or 0)
                agg["total_ms"].append(row.get("total_ms") or 0)
    return {
        "|".join(key): {
            "n": row["n"],
            "fetch_p50": r264_analyze.pct(row["fetch_ms"], .5),
            "total_p50": r264_analyze.pct(row["total_ms"], .5),
            "total_p90": r264_analyze.pct(row["total_ms"], .9),
        }
        for key, row in sorted(out.items())
    }


def main(events_path):
    events_path = Path(events_path)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        base = r264_analyze.main(events_path)
    root = events_path.parent
    rows = [row for row in read_jsonl(events_path) if row.get("kind") == "race"]
    base["winner_timing"] = winner_timing(rows)
    base["dynamic_transport_rescues"] = dynamic_transport_rescues(rows)
    base["http_cost"] = {
        arm: http_cost(root / arm / "engine.log")
        for arm in ("baseline", "dynamic")
    }
    print(json.dumps(base, indent=2, sort_keys=True))
    return base


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "runs/r271/live-warm-http/events.jsonl"
    result = main(target)
    if len(sys.argv) > 2:
        Path(sys.argv[2]).write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
