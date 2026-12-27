#!/usr/bin/env python3
"""R300 metadata-CID north-star measurement with 30 minute existence audit.

The clock starts when fetchd ingress first hands a metadata CID to the downloader
path. Passive wantsniff and IPNI intake are disabled so pre-chain knowledge does
not enter this downloader-only measurement. Errors are re-audited 30 minutes
later; only CIDs with no hash-verified content on either the production-shaped
accelerator path or an independent audit Kubo are classified as operationally
nonexistent/unpublished.
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
AB_KUBO = Path(os.environ.get("R300_AB_KUBO", "/home/ubuntu/repos/ipfs-accelerator/bin/ab-kubo")).resolve()
ACCELERATORD = Path(os.environ.get("R300_ACCELERATORD", ROOT / "bin/acceleratord")).resolve()
MAIN_VENV_PYTHON = Path(os.environ.get("R300_PYTHON", "/home/ubuntu/repos/ipfs-accelerator/.venv/bin/python"))
sys.path.insert(0, str(ROOT / "services/fetchd/src"))
os.environ.setdefault("ENABLE_UNIXFS_PATHS", "1")
import fetchd_core as fc  # noqa: E402


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_tcp(port, proc=None, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"process exited {proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=.3):
                return
        except OSError:
            time.sleep(.08)
    raise RuntimeError("port_timeout")


def rpc_json(port, method, timeout=3):
    try:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api/v0/{method}", data=b"", method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as res:
            return json.loads(res.read().decode())
    except Exception:
        return {}


def usage(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        parts = stat[stat.rindex(")") + 2:].split()
        ticks = os.sysconf("SC_CLK_TCK")
        cpu = (int(parts[11]) + int(parts[12])) / ticks
        rss = 0
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1])
                break
        return {"cpu_s": cpu, "rss_kib": rss}
    except Exception:
        return {"cpu_s": 0, "rss_kib": 0}


class Proc:
    def __init__(self, name, argv, cwd, log, env=None):
        self.name, self.argv, self.cwd, self.env = name, [str(x) for x in argv], Path(cwd), env
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.log = open(log, "w")
        self.proc = subprocess.Popen(self.argv, cwd=self.cwd, stdout=self.log, stderr=subprocess.STDOUT,
                                     env=self.env, start_new_session=True)

    def stop(self):
        if self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        try:
            self.proc.wait(8)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.proc.wait()
        self.log.close()


class R300Lab:
    def __init__(self, work):
        self.work = Path(work).resolve()
        if self.work.exists():
            shutil.rmtree(self.work)
        self.work.mkdir(parents=True)
        self.procs = {}
        self.ports = {}

    def start_kubo(self, name):
        rpc, gateway = free_port(), free_port()
        env = os.environ.copy()
        env.update({"LAB_PREHEAT_RPC": "1", "LAB_RPC_LISTEN": f"127.0.0.1:{rpc}",
                    "LAB_GATEWAY_LISTEN": f"127.0.0.1:{gateway}"})
        p = Proc(name, [AB_KUBO], self.work / name, self.work / f"{name}.log", env)
        wait_tcp(rpc, p.proc)
        wait_tcp(gateway, p.proc)
        self.procs[name] = p
        self.ports[name] = {"rpc": rpc, "gateway": gateway}

    def start(self):
        self.start_kubo("backing")
        self.start_kubo("audit")
        time.sleep(3)
        b = self.ports["backing"]
        engine_socket = self.work / "engine.sock"
        engine_port = free_port()
        env = os.environ.copy()
        env.update({
            "ENGINE_PROVIDER_RACE": "1", "ENGINE_PROVIDER_CANCEL": "1", "ENGINE_WARM_HTTP_RACE": "1",
            "IPFS_FALLBACK_GATEWAYS": "https://ipfs.filebase.io",
            "ENGINE_PUMP_GATEWAY": "https://pump.mypinata.cloud",
            "ENGINE_FLAP_GATEWAY": "https://flap.mypinata.cloud",
            "GATEWAY_MAX_FILE_MB": "8", "GATEWAY_READ_DEADLINE_MS": "5000",
            "IMAGE_PREFETCH_MB": "8", "ENABLE_DAG_BATCH": "auto", "ENABLE_UNIXFS_PATHS": "1",
            "ENABLE_FILEBASE_FALLBACK": "1", "INTAKE_WANTFEED_ENABLED": "0",
            "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost",
        })
        p = Proc("engine", [ACCELERATORD, "-socket", engine_socket, "-kubo", f"http://127.0.0.1:{b['rpc']}",
                            "-gateway", f"http://127.0.0.1:{b['gateway']}", "-gateway-port", engine_port],
                 self.work / "engine-home", self.work / "engine.log", env)
        wait_tcp(engine_port, p.proc)
        self.procs["engine"] = p
        self.ports["engine"] = {"gateway": engine_port}
        self.engine_socket = engine_socket

        env = os.environ.copy()
        env.update({
            "IPFS_API": f"http://127.0.0.1:{b['rpc']}",
            "IPFS_GATEWAY": f"http://127.0.0.1:{b['gateway']}",
            "PUBLIC_GATEWAY": f"http://127.0.0.1:{b['gateway']}",
            "STATE_DB": str(self.work / "state.sqlite"),
            "ACCELERATOR_SOCKET": str(engine_socket),
            "ENABLE_FEED": "1", "INTAKE_SOLANA_ENABLED": "1", "INTAKE_BSC_ENABLED": "0",
            "INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT": "wss://pumpdev.io/ws",
            "INTAKE_IPNI_ENABLED": "0",
            "INTAKE_WANTSNIFF_ENABLED": "0",
            "FIELD_DATA_PATH": str(self.work),
            "IPFS_FALLBACK_GATEWAYS": "https://ipfs.filebase.io",
            "BIND": "127.0.0.1", "PORT": str(free_port()),
            "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost",
        })
        field_copy = self.work / "field-src"
        shutil.copytree(ROOT / "services/field", field_copy, ignore=shutil.ignore_patterns("__pycache__"))
        service = field_copy / "service.py"
        text = service.read_text()
        needle = "token=mint,mint=mint,accepted=accepted"
        if "token=mint,mint=mint,metadata_cid=meta,accepted=accepted" not in text:
            if needle not in text:
                raise RuntimeError("field ingress patch point missing")
            text = text.replace(needle, "token=mint,mint=mint,metadata_cid=meta,accepted=accepted", 1)
            service.write_text(text)
        env["PYTHONPATH"] = f"{field_copy}:{ROOT / 'services/fetchd/src'}"
        python = MAIN_VENV_PYTHON if MAIN_VENV_PYTHON.exists() else Path(sys.executable)
        p = Proc("fetchd", [python, service], field_copy, self.work / "fetchd.log", env)
        self.procs["fetchd"] = p

    def snapshot(self):
        out = {"wall": time.time(), "proc": {}, "kubo": {}}
        for name, proc in self.procs.items():
            out["proc"][name] = usage(proc.proc.pid) if proc.proc.poll() is None else {"exited": proc.proc.returncode}
        for name in ("backing", "audit"):
            out["kubo"][name] = {"bw": rpc_json(self.ports[name]["rpc"], "stats/bw"),
                                 "bitswap": rpc_json(self.ports[name]["rpc"], "stats/bitswap")}
        return out

    def healthy(self):
        bad = {name: p.proc.returncode for name, p in self.procs.items() if p.proc.poll() is not None}
        return not bad, bad

    def stop(self):
        for name in ("fetchd", "engine", "backing", "audit"):
            p = self.procs.get(name)
            if p:
                p.stop()


def read_gateway(port, ref, timeout=5, limit=8 << 20):
    start = time.monotonic()
    row = {"ref": ref}
    url = f"http://127.0.0.1:{port}/ipfs/" + ref.replace("ipfs://", "", 1)
    digest = hashlib.sha256()
    size = 0
    body_prefix = b""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "ipfs-accelerator-r300/1"})
        with urllib.request.urlopen(req, timeout=timeout) as res:
            row["status"] = res.status
            row["content_type"] = res.headers.get("Content-Type", "")
            row["ttfb_ms"] = round((time.monotonic() - start) * 1000, 2)
            while size <= limit:
                chunk = res.read(65536)
                if not chunk:
                    break
                size += len(chunk)
                digest.update(chunk)
                if len(body_prefix) < (1 << 20):
                    body_prefix += chunk[:(1 << 20) - len(body_prefix)]
                if time.monotonic() - start > timeout:
                    raise TimeoutError("overall_timeout")
            if size > limit:
                raise ValueError("too_large")
        if not size:
            raise ValueError("empty")
        row.update(bytes=size, sha=digest.hexdigest(), body_prefix=body_prefix)
    except urllib.error.HTTPError as e:
        row.update(error="http_" + str(e.code), status=e.code)
    except Exception as e:
        row.update(error=type(e).__name__)
    row["ms"] = round((time.monotonic() - start) * 1000, 2)
    return row


def strip_body(row):
    row = dict(row)
    row.pop("body_prefix", None)
    return row


def measure_chain(port, metadata_cid, deadline, event_t):
    wall_start = event_t
    out = {"arm": "accelerator"}

    def total_ms():
        return round(max(0.0, time.time() - wall_start) * 1000, 2)

    def remaining_seconds():
        return deadline - max(0.0, time.time() - wall_start)

    meta = read_gateway(port, metadata_cid, timeout=max(.001, remaining_seconds()), limit=1 << 20)
    meta_body = meta.pop("body_prefix", b"")
    out["metadata"] = meta
    if "error" in meta:
        out.update(status="metadata_failed", error=meta.get("error"), ms=total_ms())
        return out
    metadata_image_ref = ""
    try:
        doc = json.loads(meta_body.decode())
        metadata_image_ref = str(doc.get("image") or doc.get("imageUri") or doc.get("image_uri") or "")
        ref = fc.image_hint(metadata_image_ref)
    except Exception:
        ref = ""
    if not ref:
        out.update(status="unsupported_image_ref", raw_image_ref=metadata_image_ref[:512], ms=total_ms())
        return out
    cid, tail = fc.split_ipfs_ref(ref)
    read_ref = cid + tail
    remaining = remaining_seconds()
    if remaining <= 0:
        image = {"ref": read_ref, "error": "deadline_exceeded", "ms": 0}
    else:
        image = read_gateway(port, read_ref, timeout=remaining, limit=8 << 20)
        image_body = image.pop("body_prefix", b"")
        if "error" not in image and not fc.looks_like_image(image_body, image.get("content_type") or ""):
            image["error"] = "non_image_content"
    out["image"] = image
    out["image_ref"] = ref
    out["image_cid"] = cid
    out["ms"] = total_ms()
    out["status"] = "image_failed" if "error" in image else "ok"
    return out


def log_row_time(row):
    try:
        return dt.datetime.fromisoformat(str(row.get("at") or "").replace("Z", "+00:00")).timestamp()
    except Exception:
        return time.time()


def tail_ingress(path, end, callback):
    while not path.exists() and time.time() < end:
        time.sleep(.05)
    if not path.exists():
        return
    with path.open() as fh:
        fh.seek(0, 2)
        while time.time() < end:
            line = fh.readline()
            if not line:
                time.sleep(.01)
                continue
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("event") != "ingress" or not row.get("accepted"):
                continue
            meta = row.get("metadata_cid")
            token = row.get("token") or row.get("mint")
            if meta and token:
                callback(log_row_time(row), token, meta)


def parse_image_ref(metadata_bytes):
    try:
        doc = json.loads(metadata_bytes.decode())
        return fc.image_hint(doc.get("image") or doc.get("imageUri") or doc.get("image_uri")) or ""
    except Exception:
        return ""


def fetch_existence(ports, cid, timeout=25, limit=8 << 20):
    with cf.ThreadPoolExecutor(2) as pool:
        futures = {
            pool.submit(read_gateway, ports["audit"]["gateway"], cid, timeout, limit): "audit-kubo",
            pool.submit(read_gateway, ports["engine"]["gateway"], cid, timeout, limit): "accelerator",
        }
        rows = {}
        for fut in cf.as_completed(futures):
            rows[futures[fut]] = fut.result()
    successes = {k: v for k, v in rows.items() if "error" not in v}
    return {"exists": bool(successes), "winner": sorted(successes)[0] if successes else "",
            "paths": {k: strip_body(v) for k, v in rows.items()},
            "metadata_body": next((v.get("body_prefix", b"") for v in rows.values() if "error" not in v), b"")}


def audit_event(event, ports, audit_timeout=25):
    out = {"metadata_cid": event["metadata_cid"], "token": event["token"], "event_t": event["event_t"],
           "original_status": event["race"].get("status"), "audit_t": time.time()}
    meta_cid = event["metadata_cid"]
    image_ref = event["race"].get("image_ref") or ""
    image_cid = event["race"].get("image_cid") or ""
    need_metadata = event["race"].get("status") == "metadata_failed"
    if need_metadata:
        meta = fetch_existence(ports, meta_cid, timeout=audit_timeout, limit=1 << 20)
        out["metadata_audit"] = {k: v for k, v in meta.items() if k != "metadata_body"}
        if not meta["exists"]:
            out["classification"] = "nonexistent_metadata"
            return out
        if not image_ref:
            image_ref = parse_image_ref(meta["metadata_body"])
            if image_ref:
                try:
                    image_cid, _tail = fc.split_ipfs_ref(image_ref)
                except Exception:
                    image_cid = ""
    if not image_ref:
        out["classification"] = "unsupported_image_ref"
        return out
    try:
        image_cid, image_tail = fc.split_ipfs_ref(image_ref)
    except Exception:
        image_cid, image_tail = "", ""
    if not image_cid:
        out["classification"] = "unsupported_image_ref"
        return out
    image = fetch_existence(ports, image_cid + image_tail, timeout=audit_timeout, limit=8 << 20)
    out["image_cid"] = image_cid
    out["image_path"] = image_tail
    out["image_audit"] = {k: v for k, v in image.items() if k != "metadata_body"}
    out["classification"] = "exists_but_late_or_failed" if image["exists"] else "nonexistent_image"
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=1800)
    ap.add_argument("--warmup", type=int, default=60)
    ap.add_argument("--audit-after", type=int, default=1800)
    ap.add_argument("--audit-timeout", type=int, default=25)
    ap.add_argument("--deadline", type=float, default=5.0)
    ap.add_argument("--out", default=str(ROOT / "runs/r300/northstar-audit"))
    args = ap.parse_args()
    outdir = Path(args.out).resolve()
    events_path = outdir / "events.jsonl"
    if outdir.exists() and any(outdir.iterdir()):
        raise SystemExit(f"refusing to reuse non-empty output directory: {outdir}")
    outdir.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()
    rows = []
    seen = set()
    duplicates = 0
    audit_candidates = []
    lab = R300Lab(outdir / "lab")
    executor = cf.ThreadPoolExecutor(8)
    futures = []

    def emit(row):
        with lock:
            rows.append(row)
            with events_path.open("a") as fh:
                fh.write(json.dumps(row, sort_keys=True, separators=(",", ":"), default=str) + "\n")

    try:
        lab.start()
        emit({"kind": "start", "t": time.time(), "ports": lab.ports, "seconds": args.seconds,
              "warmup": args.warmup, "deadline": args.deadline, "audit_after": args.audit_after,
              "intake_shape": "pumpdev-only; wantsniff/ipni disabled", "snapshot": lab.snapshot()})
        time.sleep(args.warmup)
        emit({"kind": "measure_start", "t": time.time(), "snapshot": lab.snapshot()})

        def submit(event_t, token, meta):
            nonlocal duplicates
            if meta in seen:
                duplicates += 1
                emit({"kind": "duplicate_event", "t": event_t, "token": token, "metadata_cid": meta})
                return
            seen.add(meta)
            emit({"kind": "event", "t": event_t, "token": token, "metadata_cid": meta})

            def race():
                result = measure_chain(lab.ports["engine"]["gateway"], meta, args.deadline, event_t)
                row = {"kind": "race", "event_t": event_t, "token": token, "metadata_cid": meta, "arm": result}
                emit(row)
                if result.get("status") in ("metadata_failed", "image_failed"):
                    audit_candidates.append({"event_t": event_t, "token": token, "metadata_cid": meta, "race": result})

            futures.append(executor.submit(race))

        tail_ingress(lab.work / "fetchd.log", time.time() + args.seconds, submit)
        for fut in cf.as_completed(futures, timeout=20):
            fut.result()

        pending = sorted(audit_candidates, key=lambda x: x["event_t"])
        while pending:
            due = pending[0]["event_t"] + args.audit_after
            delay = due - time.time()
            if delay > 0:
                time.sleep(min(delay, 5))
                continue
            ready = [x for x in pending if x["event_t"] + args.audit_after <= time.time()]
            pending = pending[len(ready):]
            with cf.ThreadPoolExecutor(4) as pool:
                futs = [pool.submit(audit_event, x, lab.ports, args.audit_timeout) for x in ready]
                for fut in cf.as_completed(futs):
                    row = fut.result()
                    row["kind"] = "audit"
                    emit(row)

        healthy, bad = lab.healthy()
        emit({"kind": "end", "t": time.time(), "healthy": healthy, "bad": bad, "submitted": len(seen),
              "duplicates": duplicates, "snapshot": lab.snapshot()})
    finally:
        lab.stop()
        executor.shutdown(wait=False, cancel_futures=True)


if __name__ == "__main__":
    main()
