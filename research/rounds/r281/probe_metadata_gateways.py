#!/usr/bin/env python3
"""R281 passive fresh-metadata gateway race probe.

No accelerator state is used. Each unique PumpDev metadata CID is fetched once
per public candidate in isolated threads; results are written to JSONL.
"""
import argparse
import concurrent.futures as cf
import json
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import threading
from pathlib import Path

import websockets.sync.client


def raw_cid(c):
    return c.startswith("bafk")


def candidates(c):
    suffix = "/ipfs/" + c
    car_suffix = suffix + "?format=car&dag-scope=all"
    rows = []
    for name, base in (
        ("filebase", "https://ipfs.filebase.io"),
        ("ipfsio", "https://ipfs.io"),
        ("dweb", "https://dweb.link"),
        ("w3s", "https://w3s.link"),
    ):
        rows.append((name + ("-raw" if raw_cid(c) else "-car"), base + (suffix if raw_cid(c) else car_suffix)))
    rows.append(("pump-plain", "https://pump.mypinata.cloud" + suffix))
    if not raw_cid(c):
        rows.append(("ipfsio-plain", "https://ipfs.io" + suffix))
        rows.append(("filebase-plain", "https://ipfs.filebase.io" + suffix))
    return rows


def fetch(name, url, timeout):
    start = time.monotonic()
    req = urllib.request.Request(url, headers={"User-Agent": "ipfs-accelerator-r281-probe/1"})
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ssl.create_default_context()) as res:
            first = None
            total = 0
            while True:
                chunk = res.read(65536)
                if not chunk:
                    break
                if first is None:
                    first = time.monotonic()
                total += len(chunk)
                if total > (1 << 20) + 262144:
                    return {"lane": name, "url": url, "status": res.status, "error": "too_large", "ms": round((time.monotonic() - start) * 1000, 2)}
            end = time.monotonic()
            return {"lane": name, "url": url, "status": res.status, "bytes": total,
                    "ttfb_ms": round(((first or end) - start) * 1000, 2), "ms": round((end - start) * 1000, 2)}
    except urllib.error.HTTPError as e:
        try:
            e.read(256)
        except Exception:
            pass
        return {"lane": name, "url": url, "status": e.code, "error": "http", "ms": round((time.monotonic() - start) * 1000, 2)}
    except Exception as e:
        return {"lane": name, "url": url, "error": type(e).__name__, "detail": str(e)[:120], "ms": round((time.monotonic() - start) * 1000, 2)}


def probe(c, timeout):
    start = time.monotonic()
    with cf.ThreadPoolExecutor(max_workers=8) as pool:
        rows = list(pool.map(lambda x: fetch(x[0], x[1], timeout), candidates(c)))
    ok = [x for x in rows if x.get("status") == 200 and not x.get("error")]
    first = min(ok, key=lambda x: x["ms"]) if ok else None
    return {"metadata_cid": c, "start_t": time.time(), "wall_ms": round((time.monotonic() - start) * 1000, 2),
            "winner": first, "rows": rows}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--timeout", type=float, default=8)
    parser.add_argument("--out", default="runs/r281/metadata-gateway-probe.jsonl")
    args = parser.parse_args()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    seen = set()
    end = time.time() + args.seconds
    with out.open("w") as fh, cf.ThreadPoolExecutor(max_workers=4) as probes:
        pending = []
        lock = threading.Lock()

        def emit(row):
            with lock:
                fh.write(json.dumps(row, sort_keys=True) + "\n")
                fh.flush()

        def complete(fut):
            row = fut.result()
            row["kind"] = "probe"
            emit(row)

        while time.time() < end:
            try:
                with websockets.sync.client.connect("wss://pumpdev.io/ws", open_timeout=8, ping_interval=20, ping_timeout=20, max_size=2 << 20) as ws:
                    ws.send(json.dumps({"method": "subscribeNewToken"}))
                    emit({"kind": "feed_connected", "t": time.time()})
                    while time.time() < end:
                        try:
                            raw = ws.recv(timeout=max(1, end - time.time()))
                        except TimeoutError:
                            break
                        try:
                            event = json.loads(raw)
                        except ValueError:
                            continue
                        data = event.get("data") if isinstance(event.get("data"), dict) else event
                        if not isinstance(data, dict) or data.get("txType") not in (None, "create"):
                            continue
                        uri = data.get("uri") or data.get("metadataUri") or data.get("metadata_uri") or ""
                        parts = urllib.parse.urlparse(uri)
                        bits = [x for x in parts.path.split("/") if x]
                        c = ""
                        for i, bit in enumerate(bits):
                            if bit == "ipfs" and i + 1 < len(bits):
                                c = bits[i + 1]
                                break
                        if not c or c in seen:
                            continue
                        seen.add(c)
                        row = {"kind": "event", "t": time.time(), "metadata_cid": c, "uri_host": parts.netloc, "token": data.get("mint") or data.get("token") or ""}
                        emit(row)
                        fut = probes.submit(probe, c, args.timeout)
                        fut.add_done_callback(complete)
                        pending.append(fut)
            except Exception as e:
                emit({"kind": "feed_error", "t": time.time(), "error": type(e).__name__, "detail": str(e)[:120]})
                if time.time() < end:
                    time.sleep(2)
        for fut in pending:
            fut.result()
        emit({"kind": "end", "t": time.time(), "events": len(seen), "probes": len(pending)})


if __name__ == "__main__":
    main()
