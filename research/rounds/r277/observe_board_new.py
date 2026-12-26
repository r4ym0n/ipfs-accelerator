#!/usr/bin/env python3
"""Poll pump's public board/new endpoint and record first direct-image sightings."""
import argparse
import json
import os
import time
import urllib.parse
import urllib.request

SOLANA_CAIP2 = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"


def observe(path, duration=600, interval=0.4, limit=100):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    query = {
        "window": "1h",
        "limit": str(limit),
        "chains": SOLANA_CAIP2,
        "hot": "label",
    }
    url = "https://frontend-api-v3.pump.fun/coins/boards/new?" + urllib.parse.urlencode(query)
    seen = set()
    start = time.time()
    end = start + duration
    with open(path, "w", encoding="utf-8") as out:
        out.write(json.dumps({
            "type": "run", "event": "start", "time_ms": time.time() * 1000,
            "mono_ns": time.monotonic_ns(), "interval": interval, "limit": limit,
        }) + "\n")
        while time.time() < end:
            at = time.time()
            mono_ns = time.monotonic_ns()
            try:
                request = urllib.request.Request(url, headers={
                    "User-Agent": "ipfs-accelerator-r277/1",
                    "Accept": "application/json",
                    "Origin": "https://pump.fun",
                })
                with urllib.request.urlopen(request, timeout=4) as response:
                    obj = json.load(response)
                row = {
                    "type": "board_poll", "time_ms": at * 1000, "mono_ns": mono_ns,
                    "as_of_ms": obj.get("as_of_ms"), "version": str(obj.get("version")),
                    "coins": len(obj.get("coins") or []),
                    "elapsed_ms": (time.time() - at) * 1000,
                }
                out.write(json.dumps(row, separators=(",", ":")) + "\n")
                for coin in obj.get("coins") or []:
                    mint = coin.get("mint") or ""
                    if not mint or mint in seen:
                        continue
                    seen.add(mint)
                    row = {
                        "type": "board_coin", "time_ms": at * 1000, "mono_ns": mono_ns,
                        "as_of_ms": obj.get("as_of_ms"), "version": str(obj.get("version")),
                        "mint": mint, "image_uri": coin.get("image_uri") or "",
                        "created_timestamp": coin.get("created_timestamp"),
                        "program": coin.get("program") or "",
                        "launchpad": coin.get("launchpad") or "",
                        "chain_id": coin.get("chain_id") or "",
                    }
                    out.write(json.dumps(row, separators=(",", ":")) + "\n")
                out.flush()
            except Exception as exc:  # noqa: BLE001
                row = {
                    "type": "board_poll", "time_ms": at * 1000, "mono_ns": mono_ns,
                    "error": type(exc).__name__ + ":" + str(exc)[:100],
                }
                out.write(json.dumps(row, separators=(",", ":")) + "\n")
                out.flush()
            time.sleep(interval)
        out.write(json.dumps({
            "type": "run", "event": "end", "time_ms": time.time() * 1000,
            "mono_ns": time.monotonic_ns(), "seen": len(seen),
        }) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True)
    parser.add_argument("--duration", type=float, default=600)
    parser.add_argument("--interval", type=float, default=0.4)
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()
    observe(args.out, args.duration, args.interval, args.limit)


if __name__ == "__main__":
    main()
