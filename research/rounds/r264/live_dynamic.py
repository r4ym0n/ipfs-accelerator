#!/usr/bin/env python3
"""R264 live paired test for exact-want dynamic provider activation.

Two isolated accelerators race the same fresh pumpdev metadata/image CIDs. Both
connect to WPt/WMW/WPW for inbound observation; only the dynamic arm may use
them as outbound CID-scoped providers. Fake Kubo instances are memory-only.
"""
import argparse
import asyncio
import concurrent.futures as cf
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "research/rounds/r253"))
sys.path.insert(0, str(ROOT / "research/rounds/r249"))

import fake_kubo  # noqa: E402
import observe_active_perception as ap  # noqa: E402
import websockets  # noqa: E402

DYNAMIC_IDS = {
    "WPt": "12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx",
    "WMW": "12D3KooWMWTgKkzWcQH3PkoWLii2Q69nFPQjBWVTHYxhYZ9ZT4qZ",
    "WPW": "12D3KooWPWaqxqahnjb9vR57EixTZ3NaQTr1Y57qho9p1CZ57WM6",
}


def public_ip4(addr):
    parts = addr.split("/")
    if len(parts) < 4 or parts[1] != "ip4":
        return False
    try:
        import ipaddress
        ip = ipaddress.ip_address(parts[2])
    except ValueError:
        return False
    return not (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_unspecified)


def score_addr(addr):
    if "/p2p-circuit" in addr or "/certhash" in addr or "/webtransport" in addr:
        return 9
    if public_ip4(addr) and "/tcp/" in addr and "/ws" not in addr:
        return 0
    if public_ip4(addr) and "/udp/" in addr and "quic-v1" in addr and "webrtc" not in addr:
        return 1
    if addr.startswith("/dns4/") and "/tcp/" in addr and "/ws" not in addr:
        return 2
    return 9


def resolve_dynamic_peers(names=None):
    out = {}
    selected = names or list(DYNAMIC_IDS)
    for name in selected:
        target = DYNAMIC_IDS[name]
        url = f"https://delegated-ipfs.dev/routing/v1/peers/{target}"
        req = urllib.request.Request(url, headers={"User-Agent": "ipfs-accelerator-lab/1"})
        with urllib.request.urlopen(req, timeout=15) as res:
            row = json.loads(res.read().decode())
        match = next((x for x in row.get("Peers") or [] if x.get("ID") == target), {})
        addrs = sorted((a for a in match.get("Addrs") or [] if score_addr(a) < 9), key=score_addr)
        if not addrs:
            raise RuntimeError("no_public_addr:" + name)
        out[name] = addrs[0] + "/p2p/" + target
    return out


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=12):
        super().__init__("localhost", timeout=timeout)
        self.unix_path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.unix_path)


def unix_request(path, method, target, payload=None, timeout=12):
    conn = UnixHTTPConnection(path, timeout)
    try:
        body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
        conn.request(method, target, body, {"Content-Type": "application/json"} if body else {})
        res = conn.getresponse()
        data = res.read(1 << 20)
        row = {"http_status": res.status}
        if data:
            try:
                row.update(json.loads(data.decode()))
            except (ValueError, UnicodeDecodeError):
                row["body"] = data[:160].decode("utf-8", "replace")
        return row
    except Exception as exc:
        return {"error": type(exc).__name__, "error_detail": str(exc)[:160]}
    finally:
        conn.close()


def get_json(port, path, timeout=3):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=timeout) as res:
            return json.loads(res.read().decode())
    except Exception:
        return None


class Arm:
    def __init__(self, name, work, binary, dynamic_peers, dynamic, warm_http=False):
        self.name = name
        self.work = Path(work)
        self.work.mkdir(parents=True, exist_ok=True)
        self.store = fake_kubo.Store()
        self.server = fake_kubo.ThreadingHTTPServer(("127.0.0.1", 0), fake_kubo.make_handler(self.store)) if hasattr(fake_kubo, "ThreadingHTTPServer") else None
        if self.server is None:
            from http.server import ThreadingHTTPServer
            self.server = ThreadingHTTPServer(("127.0.0.1", 0), fake_kubo.make_handler(self.store))
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.socket = self.work / "engine.sock"
        self.log = open(self.work / "engine.log", "w")
        env = os.environ.copy()
        env.update({
            "INTAKE_WANTFEED_ENABLED": "1",
            "ENGINE_PROVIDER_RACE": "1",
            "ENGINE_PROVIDER_CANCEL": "1",
            "ENGINE_WARM_HTTP_RACE": "1" if warm_http else "0",
            "ENABLE_DAG_BATCH": "auto",
            "ENABLE_UNIXFS_PATHS": "0",
            "ACCELERATOR_OBSERVE_PEERS": ",".join(dynamic_peers.values()),
        })
        if dynamic:
            env["ACCELERATOR_DYNAMIC_PEERS"] = ",".join(dynamic_peers.values())
        else:
            env.pop("ACCELERATOR_DYNAMIC_PEERS", None)
        self.proc = subprocess.Popen([
            str(binary), "-socket", str(self.socket), "-kubo", f"http://127.0.0.1:{self.port}",
        ], cwd=self.work, stdout=self.log, stderr=subprocess.STDOUT, env=env)

    def wait_ready(self, timeout=12):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(self.name + "_engine_exit")
            if self.socket.exists():
                row = unix_request(str(self.socket), "GET", "/v1/peers", timeout=2)
                if isinstance(row.get("peers"), list):
                    return row
            time.sleep(.1)
        raise RuntimeError(self.name + "_engine_ready")

    def post_task(self, c, kind):
        return unix_request(str(self.socket), "POST", "/v1/tasks", {
            "cid": c, "kind": kind, "source": "solana", "priority": "confirmed", "upstream": "pump",
        }, timeout=14)

    def block_get(self, c, limit=1 << 20):
        try:
            url = f"http://127.0.0.1:{self.port}/api/v0/block/get?arg={c}"
            with urllib.request.urlopen(url, timeout=3) as res:
                data = res.read(limit + 1)
                return data if len(data) <= limit else None
        except Exception:
            return None

    def peers(self):
        return unix_request(str(self.socket), "GET", "/v1/peers", timeout=3)

    def activations(self):
        row = self.peers()
        return sum(x.get("dynamic_activations") or 0 for x in row.get("peers") or [])

    def close(self):
        if self.proc.poll() is None:
            self.proc.terminate()
        try:
            self.proc.wait(8)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.log.close()
        self.server.shutdown()
        self.server.server_close()


def race_arm(arm, event):
    started = time.time()
    meta_cid = event["metadata_cid"]
    out = {"arm": arm.name, "metadata_cid": meta_cid, "start_t": started,
           "dynamic_activations_before": arm.activations()}
    meta = arm.post_task(meta_cid, "metadata")
    meta_done = time.time()
    out["metadata"] = meta
    out["metadata_wall_ms"] = round((meta_done - started) * 1000, 2)
    if meta.get("http_status") != 200:
        out.update(status="metadata_failed", ready_ms=None, end_t=time.time(),
                   dynamic_activations_after=arm.activations())
        return out
    body = arm.block_get(meta_cid)
    obj, inline = ap.metadata_json(body or b"") if body else (None, False)
    image_ref = obj.get("image") if isinstance(obj, dict) else ""
    image_cid = ap.ipfs_root(image_ref or "")
    out["metadata_inline_unixfs"] = inline
    out["image_ref_kind"] = ap.cid_category(image_ref or "")
    out["image_cid"] = image_cid
    if not image_cid:
        out.update(status="unsupported_image_ref", ready_ms=None, end_t=time.time(),
                   dynamic_activations_after=arm.activations())
        return out
    image = arm.post_task(image_cid, "image")
    end = time.time()
    out["image"] = image
    out["image_wall_after_metadata_ms"] = round((end - meta_done) * 1000, 2)
    out["ready_ms"] = round((end - started) * 1000, 2)
    out["end_t"] = end
    out["status"] = "ok" if image.get("http_status") == 200 else "image_failed"
    out["dynamic_activations_after"] = arm.activations()
    return out


async def watch_pumpdev(end, callback):
    while time.time() < end:
        try:
            async with websockets.connect("wss://pumpdev.io/ws", open_timeout=8, ping_interval=20, ping_timeout=20, max_size=2 << 20) as ws:
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                callback({"kind": "feed_connected", "t": time.time(), "source": "pumpdev"})
                while time.time() < end:
                    raw = await asyncio.wait_for(ws.recv(), timeout=max(1, end - time.time()))
                    try:
                        event = json.loads(raw)
                    except ValueError:
                        continue
                    data = event.get("data") if isinstance(event.get("data"), dict) else event
                    if not isinstance(data, dict) or data.get("txType") not in (None, "create"):
                        continue
                    mint = data.get("mint") or data.get("token") or ""
                    uri = data.get("uri") or data.get("metadataUri") or data.get("metadata_uri") or ""
                    cid = ap.ipfs_root(uri)
                    if mint and cid:
                        callback({"kind": "event", "t": time.time(), "chain": "solana", "source": "pumpdev", "token": mint, "metadata_cid": cid})
        except Exception as exc:
            callback({"kind": "feed_error", "t": time.time(), "source": "pumpdev", "error": type(exc).__name__, "detail": str(exc)[:120]})
            if time.time() < end:
                await asyncio.sleep(2)


def run(args):
    work = Path(args.out).resolve()
    work.mkdir(parents=True, exist_ok=True)
    names = [x for x in args.peer_names.split(",") if x]
    unknown = sorted(set(names) - set(DYNAMIC_IDS))
    if unknown:
        raise SystemExit("unknown dynamic peers: " + ",".join(unknown))
    peers = resolve_dynamic_peers(names)
    (work / "dynamic-peers.json").write_text(json.dumps(peers, indent=2, sort_keys=True) + "\n")
    arms = [
        Arm("baseline", work / "baseline", args.binary, peers, False, args.warm_http),
        Arm("dynamic", work / "dynamic", args.binary, peers, True, args.warm_http),
    ]
    out = open(work / "events.jsonl", "w", encoding="utf-8")
    lock = threading.Lock()
    seen = set()
    executor = cf.ThreadPoolExecutor(max_workers=args.workers)
    futures = []

    def emit(row):
        with lock:
            out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
            out.flush()

    def submit(row):
        emit(row)
        if row.get("kind") != "event":
            return
        c = row.get("metadata_cid") or ""
        with lock:
            if c in seen:
                return
            seen.add(c)
            alternate = len(seen) % 2
        def paired():
            rows = []
            ordered = list(reversed(arms)) if alternate else list(arms)
            with cf.ThreadPoolExecutor(max_workers=2) as pair:
                fs = [pair.submit(race_arm, arm, row) for arm in ordered]
                for fut in cf.as_completed(fs):
                    rows.append(fut.result())
            emit({"kind": "race", "event_t": row["t"], "token": row.get("token"), "metadata_cid": c,
                  "submit_order": [arm.name for arm in ordered], "arms": {r["arm"]: r for r in rows}})
        futures.append(executor.submit(paired))

    stop_wants = threading.Event()

    def watch_wants(arm):
        while not stop_wants.is_set():
            row = unix_request(str(arm.socket), "GET", "/v1/want-signals?wait_ms=500&limit=512", timeout=2)
            signals = row.get("signals") or []
            if signals:
                emit({"kind": "wants", "t": time.time(), "arm": arm.name, "signals": signals})

    want_threads = []
    try:
        ready = {arm.name: arm.wait_ready() for arm in arms}
        emit({"kind": "start", "t": time.time(), "seconds": args.seconds, "ready": ready, "dynamic_peers": peers})
        for arm in arms:
            thread = threading.Thread(target=watch_wants, args=(arm,), daemon=True)
            thread.start()
            want_threads.append(thread)
        asyncio.run(asyncio.wait_for(watch_pumpdev(time.time() + args.seconds, submit), timeout=args.seconds + 5))
    finally:
        stop_wants.set()
        for thread in want_threads:
            thread.join(timeout=3)
        executor.shutdown(wait=True, cancel_futures=False)
        final = {}
        for arm in arms:
            final[arm.name] = {"peers": arm.peers(), "fake_kubo": get_json(arm.port, "/lab/stats")}
        emit({"kind": "end", "t": time.time(), "final": final, "submitted": len(seen)})
        out.close()
        for arm in arms:
            arm.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--peer-names", default="WPt,WMW,WPW")
    parser.add_argument("--warm-http", action="store_true")
    parser.add_argument("--binary", default=str(ROOT / "runs/r264/acceleratord-r264"))
    parser.add_argument("--out", default=str(ROOT / "runs/r264/live"))
    args = parser.parse_args()
    run(args)


if __name__ == "__main__":
    main()
