"""Drive paired production-shaped accelerator races from live chain events.

The driver consumes R252-style event JSONL without doing any public metadata
prefetch.  Each unique metadata CID is submitted concurrently to two isolated
accelerator control sockets.  The accelerators write verified blocks only to
their own in-memory fake Kubo services.
"""
import concurrent.futures
import http.client
import json
import os
import socket
import sys
import threading
import time
import urllib.parse
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/research/rounds/r249")
sys.path.insert(0, ROOT + "/services/fetchd/src")

import observe_active_perception as ap  # noqa: E402

META_LIMIT = 256 * 1024
IMAGE_LIMIT = 4 * 1024 * 1024


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=10):
        super().__init__("localhost", timeout=timeout)
        self.unix_path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.unix_path)


def post_unix(path, endpoint, payload):
    conn = UnixHTTPConnection(path, timeout=10)
    try:
        body = json.dumps(payload, separators=(",", ":"))
        conn.request("POST", endpoint, body, {"Content-Type": "application/json"})
        res = conn.getresponse()
        data = res.read(8192)
        row = {"http_status": res.status}
        if data:
            try:
                row.update(json.loads(data.decode("utf-8")))
            except (ValueError, UnicodeDecodeError):
                row["body"] = data[:160].decode("utf-8", "replace")
        return row
    except Exception as exc:
        return {"error": type(exc).__name__, "error_detail": str(exc)[:160]}
    finally:
        conn.close()


def block_get(port, c):
    url = "http://127.0.0.1:%d/api/v0/block/get?arg=%s" % (port, urllib.parse.quote(c))
    try:
        with urllib.request.urlopen(url, timeout=3) as res:
            if res.status != 200:
                return None
            return res.read(META_LIMIT + 1)
    except Exception:
        return None


def warm(sock, api, c, limit, metadata=False):
    return post_unix(sock, "/v1/warm", {
        "CID": c,
        "API": api,
        "Limit": limit,
        "Hot": False,
        "Metadata": metadata,
    })


def race_arm(arm, event, sock, api, kubo_port):
    started = time.time()
    meta_cid = event.get("metadata_cid") or ""
    out = {
        "arm": arm,
        "metadata_cid": meta_cid,
        "start_t": started,
    }
    meta = warm(sock, api, meta_cid, META_LIMIT, metadata=True)
    meta_done = time.time()
    out["metadata"] = meta
    out["metadata_wall_ms"] = round((meta_done - started) * 1000, 2)
    if meta.get("http_status") != 200:
        out.update(status="metadata_failed", ready_ms=None, end_t=time.time())
        return out

    body = block_get(kubo_port, meta_cid)
    obj, inline = ap.metadata_json(body or b"") if body else (None, False)
    image_ref = obj.get("image") if isinstance(obj, dict) else ""
    image_cid = ap.ipfs_root(image_ref or "")
    out["metadata_inline_unixfs"] = inline
    out["image_ref_kind"] = ap.cid_category(image_ref or "")
    out["image_cid"] = image_cid
    if not image_cid:
        out.update(status="unsupported_image_ref", ready_ms=None, end_t=time.time())
        return out

    image = warm(sock, api, image_cid, IMAGE_LIMIT, metadata=False)
    end = time.time()
    out["image"] = image
    out["image_wall_after_metadata_ms"] = round((end - meta_done) * 1000, 2)
    out["ready_ms"] = round((end - started) * 1000, 2)
    out["end_t"] = end
    out["status"] = "ok" if image.get("http_status") == 200 else "image_failed"
    return out


def paired_race(event, arms):
    rows = []
    submit_started = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(arms)) as pool:
        futures = [pool.submit(race_arm, arm["name"], event, arm["socket"], arm["api"], arm["kubo_port"]) for arm in arms]
        for fut in concurrent.futures.as_completed(futures):
            rows.append(fut.result())
    by_arm = {row["arm"]: row for row in rows}
    row = {
        "kind": "race",
        "chain": event.get("chain"),
        "token": event.get("token"),
        "source": event.get("source"),
        "event_t": event.get("t"),
        "chain_event_ts": event.get("chain_event_ts"),
        "metadata_cid": event.get("metadata_cid"),
        "submit_t": submit_started,
        "arms": by_arm,
    }
    return row


def follow_events(path, end_time, callback):
    pos = 0
    while time.time() < end_time:
        if not os.path.exists(path):
            time.sleep(0.2)
            continue
        with open(path, "r", encoding="utf-8") as f:
            f.seek(pos)
            while True:
                line = f.readline()
                if not line:
                    break
                pos = f.tell()
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                callback(row)
        time.sleep(0.2)


def main():
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 900
    events_path = sys.argv[2]
    outpath = sys.argv[3]
    arms = []
    for spec in sys.argv[4].split(";"):
        # name,socket,kubo_port
        name, sock, kubo_port = spec.split(",")
        api = "http://127.0.0.1:" + kubo_port
        arms.append({"name": name, "socket": sock, "kubo_port": int(kubo_port), "api": api})

    out = open(outpath, "w", encoding="utf-8")
    lock = threading.Lock()
    seen = set()
    submitted = 0
    end_time = time.time() + seconds
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=3)

    def emit(row):
        with lock:
            out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
            out.flush()

    def accept(event):
        nonlocal submitted
        if event.get("kind") != "event" or not event.get("metadata_cid"):
            return
        if event.get("metadata_ref_kind") not in (None, "root"):
            return
        cid = event["metadata_cid"]
        if cid in seen:
            return
        seen.add(cid)
        submitted += 1
        executor.submit(lambda e=dict(event): emit(paired_race(e, arms)))

    emit({"kind": "start", "t": time.time(), "seconds": seconds, "arms": [{k: v for k, v in arm.items() if k != "api"} for arm in arms]})
    try:
        follow_events(events_path, end_time, accept)
    finally:
        executor.shutdown(wait=True, cancel_futures=False)
        emit({"kind": "end", "t": time.time(), "submitted": submitted, "unique_seen": len(seen)})
        out.close()


if __name__ == "__main__":
    main()
