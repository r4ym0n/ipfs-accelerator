#!/usr/bin/env python3
"""R294 live RC.6 production-shaped accelerator vs native Kubo A/B.

A is an isolated online embedded Kubo. B is an isolated online embedded Kubo
behind the exact v0.4.0-rc.6 acceleratord plus field fetchd intake. All
listeners are loopback except wantsniff's public libp2p listener, which uses a
random high port and the same default production shape. No production service
or node is touched.
"""
import argparse
import asyncio
import concurrent.futures as cf
import datetime as dt
import hashlib
import http.client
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
RELEASE = Path(os.environ.get("R294_RELEASE_ROOT", "/home/ubuntu/repos/ipfs-accelerator-release-rc6")).resolve()
DIST = RELEASE / "dist/ipfs-accelerator-0.4.0-rc.6-linux-amd64"
AB_KUBO = Path(os.environ.get("R294_AB_KUBO", "/home/ubuntu/repos/ipfs-accelerator/bin/ab-kubo")).resolve()
sys.path.insert(0, str(RELEASE / "services/fetchd/src"))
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
            raise RuntimeError("process_exit")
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


def unix_json(path, target, timeout=3):
    class Conn(http.client.HTTPConnection):
        def connect(self):
            self.sock = socket.socket(socket.AF_UNIX)
            self.sock.settimeout(timeout)
            self.sock.connect(path)
    c = Conn("localhost", timeout=timeout)
    try:
        c.request("GET", target)
        res = c.getresponse()
        if res.status != 200:
            return {}
        return json.loads(res.read(1 << 20).decode())
    except Exception:
        return {}
    finally:
        c.close()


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
        self.proc = subprocess.Popen(self.argv, cwd=self.cwd, stdout=self.log, stderr=subprocess.STDOUT, env=self.env, start_new_session=True)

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


class R294Lab:
    def __init__(self, work):
        self.work = Path(work).resolve()
        if self.work.exists():
            shutil.rmtree(self.work)
        self.work.mkdir(parents=True)
        self.procs = {}
        self.ports = {}

    def start_kubo(self, name, control=False):
        rpc, gateway = free_port(), free_port()
        env = os.environ.copy()
        env.update({"LAB_PREHEAT_RPC": "1", "LAB_RPC_LISTEN": f"127.0.0.1:{rpc}",
                    "LAB_GATEWAY_LISTEN": f"127.0.0.1:{gateway}"})
        argv = [AB_KUBO] + (["control"] if control else [])
        p = Proc(name, argv, self.work / name, self.work / f"{name}.log", env)
        wait_tcp(rpc, p.proc)
        wait_tcp(gateway, p.proc)
        self.procs[name] = p
        self.ports[name] = {"rpc": rpc, "gateway": gateway}

    def start(self):
        self.start_kubo("native", control=True)
        self.start_kubo("backing", control=False)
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
        })
        p = Proc("engine", [DIST / "acceleratord", "-socket", engine_socket, "-kubo", f"http://127.0.0.1:{b['rpc']}",
                            "-gateway", f"http://127.0.0.1:{b['gateway']}", "-gateway-port", engine_port],
                 self.work / "engine-home", self.work / "engine.log", env)
        wait_tcp(engine_port, p.proc)
        self.procs["engine"] = p
        self.ports["engine"] = {"gateway": engine_port}
        self.engine_socket = engine_socket

        sniff_port = free_port()
        env = os.environ.copy()
        env.update({
            "IPFS_API": f"http://127.0.0.1:{b['rpc']}",
            "IPFS_GATEWAY": f"http://127.0.0.1:{b['gateway']}",
            "PUBLIC_GATEWAY": f"http://127.0.0.1:{b['gateway']}",
            "STATE_DB": str(self.work / "state.sqlite"),
            "ACCELERATOR_SOCKET": str(engine_socket),
            "ENABLE_FEED": "1", "INTAKE_SOLANA_ENABLED": "1", "INTAKE_BSC_ENABLED": "0",
            "INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT": "wss://pumpdev.io/ws",
            "INTAKE_IPNI_ENABLED": "1",
            "INTAKE_IPNI_CHECKPOINT_FILE": str(self.work / "ipni-checkpoint.json"),
            "INTAKE_IPNI_CLASSIFY_DB": str(self.work / "ipni-classify.db"),
            "FIELD_DATA_PATH": str(self.work),
            "INTAKE_WANTSNIFF_ENABLED": "1", "INTAKE_WANTSNIFF_BIN": str(DIST / "wantsniff"),
            "SNIFF_PORT": str(sniff_port),
            "WANTSNIFF_SERVE_ENABLED": "1", "WANTSNIFF_FETCH_ENABLED": "1",
            "IPFS_FALLBACK_GATEWAYS": "https://ipfs.filebase.io",
            "PYTHONPATH": f"{RELEASE / 'services/field'}:{RELEASE / 'services/fetchd/src'}",
            "BIND": "127.0.0.1", "PORT": str(free_port()),
            "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost",
        })
        field_copy = self.work / "field-src"
        shutil.copytree(RELEASE / "services/field", field_copy,
                        ignore=shutil.ignore_patterns("__pycache__"))
        service = field_copy / "service.py"
        text = service.read_text()
        needle = "token=mint,mint=mint,accepted=accepted"
        if "token=mint,mint=mint,metadata_cid=meta,accepted=accepted" not in text:
            if needle not in text:
                raise RuntimeError("field ingress patch point missing")
            text = text.replace(needle, "token=mint,mint=mint,metadata_cid=meta,accepted=accepted", 1)
            service.write_text(text)
        ads = field_copy / "ads.py"
        text = ads.read_text()
        needle = "os.statvfs('/data')"
        repl = "os.statvfs(os.getenv('FIELD_DATA_PATH', '/data'))"
        if repl not in text:
            if needle not in text:
                raise RuntimeError("field data-path patch point missing")
            text = text.replace(needle, repl)
        counter_needle = "stats['checked'] += 1"
        counter_repl = "stats['checked'] += 1\n    if isinstance(x.get('read'), int):\n        stats['probe_bitswap_fallback_bytes' if x.get('transport') == 'bitswap_fallback' else 'probe_http_read_bytes'] += x['read']"
        if counter_repl not in text:
            if counter_needle not in text:
                raise RuntimeError("field probe-byte patch point missing")
            text = text.replace(counter_needle, counter_repl, 1)
        ads.write_text(text)
        env["PYTHONPATH"] = f"{field_copy}:{RELEASE / 'services/fetchd/src'}"
        python = RELEASE / ".venv/bin/python"
        if not python.exists():
            python = Path(sys.executable)
        p = Proc("fetchd", [python, service], field_copy, self.work / "fetchd.log", env)
        self.procs["fetchd"] = p
        self.ports["wantsniff"] = {"swarm": sniff_port}

    def snapshot(self):
        out = {"wall": time.time(), "mono": time.monotonic(), "proc": {}, "kubo": {}, "engine": unix_json(str(self.engine_socket), "/v1/peers")}
        for name, proc in self.procs.items():
            out["proc"][name] = usage(proc.proc.pid) if proc.proc.poll() is None else {"exited": proc.proc.returncode}
        for name in ("native", "backing"):
            out["kubo"][name] = {"bw": rpc_json(self.ports[name]["rpc"], "stats/bw"),
                                  "bitswap": rpc_json(self.ports[name]["rpc"], "stats/bitswap")}
        return out

    def healthy(self):
        bad = {name: p.proc.returncode for name, p in self.procs.items() if p.proc.poll() is not None}
        return not bad, bad

    def stop(self):
        for name in ("fetchd", "engine", "backing", "native"):
            p = self.procs.get(name)
            if p:
                p.stop()


def read_gateway(port, ref, timeout=10, limit=8 << 20):
    start = time.monotonic()
    row = {"ref": ref}
    url = f"http://127.0.0.1:{port}/ipfs/" + ref.replace("ipfs://", "", 1)
    digest = hashlib.sha256()
    size = 0
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "ipfs-accelerator-r294/1"})
        with urllib.request.urlopen(req, timeout=timeout) as res:
            row["status"] = res.status
            row["ttfb_ms"] = round((time.monotonic() - start) * 1000, 2)
            while size <= limit:
                chunk = res.read(65536)
                if not chunk:
                    break
                size += len(chunk)
                digest.update(chunk)
                if time.monotonic() - start > timeout:
                    raise TimeoutError("overall_timeout")
            if size > limit:
                raise ValueError("too_large")
        if not size:
            raise ValueError("empty")
        row.update(bytes=size, sha=digest.hexdigest())
    except urllib.error.HTTPError as e:
        row.update(error="http_" + str(e.code), status=e.code)
    except Exception as e:
        row.update(error=type(e).__name__)
    row["ms"] = round((time.monotonic() - start) * 1000, 2)
    return row


def measure_chain(name, port, metadata_cid, deadline=10):
    started = time.monotonic()
    out = {"arm": name}
    meta = read_gateway(port, metadata_cid, timeout=deadline, limit=1 << 20)
    out["metadata"] = meta
    if "error" in meta:
        out.update(status="metadata_failed", ms=meta["ms"])
        return out
    try:
        doc = json.loads(meta.get("body", b""))
    except Exception:
        pass
    # read_gateway intentionally does not retain large bodies in rows; fetch metadata
    # bytes again from local memory is wrong, so parse from a small shadow read below.
    # This path is replaced by measure_chain_full.
    out.update(status="parse_failed", ms=meta["ms"])
    return out


def measure_chain_full(name, port, metadata_cid, deadline=10, event_t=None):
    wall_start = event_t if isinstance(event_t, (int, float)) else time.time()
    out = {"arm": name}

    def total_ms():
        return round(max(0.0, time.time() - wall_start) * 1000, 2)

    def remaining_seconds():
        return deadline - max(0.0, time.time() - wall_start)

    url = f"http://127.0.0.1:{port}/ipfs/{metadata_cid}"
    meta_body = b""
    meta_start = time.monotonic()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "ipfs-accelerator-r294/1"})
        with urllib.request.urlopen(req, timeout=max(.001, remaining_seconds())) as res:
            meta_body = res.read((1 << 20) + 1)
            if len(meta_body) > 1 << 20:
                raise ValueError("metadata_too_large")
        meta_ms = round((time.monotonic() - meta_start) * 1000, 2)
        out["metadata"] = {"ms": meta_ms, "bytes": len(meta_body), "sha": hashlib.sha256(meta_body).hexdigest()}
    except urllib.error.HTTPError as e:
        out.update(status="metadata_failed", error="http_" + str(e.code), ms=total_ms())
        return out
    except Exception as e:
        out.update(status="metadata_failed", error=type(e).__name__, ms=total_ms())
        return out
    try:
        doc = json.loads(meta_body.decode())
        ref = fc.image_hint(doc.get("image") or doc.get("imageUri") or doc.get("image_uri"))
    except Exception:
        ref = ""
    if not ref:
        out.update(status="unsupported_image_ref", ms=total_ms())
        return out
    cid, tail = fc.split_ipfs_ref(ref)
    read_ref = cid + tail
    remaining = remaining_seconds()
    if remaining <= 0:
        image = {"ref": read_ref, "error": "deadline_exceeded", "ms": 0}
    else:
        image = read_gateway(port, read_ref, timeout=remaining, limit=8 << 20)
    out["image"] = image
    out["image_ref"] = ref
    out["image_cid"] = cid
    out["ms"] = total_ms()
    if "error" in image:
        out["status"] = "image_failed"
    else:
        out["status"] = "ok"
    return out


def log_row_time(row):
    try:
        return dt.datetime.fromisoformat(str(row.get("at") or "").replace("Z", "+00:00")).timestamp()
    except Exception:
        return time.time()


def tail_ingress(path, end, callback):
    """Follow fetchd ingress lines. Seeking to EOF excludes warmup events."""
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
                early_s = float(row.get("early_ms") or 0) / 1000
                callback(log_row_time(row) - early_s, token, meta)

def percentile(xs, q):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * q))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=1800)
    ap.add_argument("--warmup", type=int, default=120)
    ap.add_argument("--out", default=str(ROOT / "runs/r294/live-rc-native"))
    args = ap.parse_args()
    outdir = Path(args.out).resolve()
    outdir.mkdir(parents=True, exist_ok=True)
    events_path = outdir / "events.jsonl"
    if events_path.exists() or (outdir / "lab").exists():
        raise SystemExit(f"refusing to reuse non-empty output directory: {outdir}")
    lock = threading.Lock()
    rows = []
    seen = set()
    lab = R294Lab(outdir / "lab")
    executor = cf.ThreadPoolExecutor(8)
    futures = []

    def emit(row):
        with lock:
            rows.append(row)
            with events_path.open("a") as fh:
                fh.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")

    try:
        lab.start()
        emit({"kind": "start", "t": time.time(), "ports": lab.ports, "seconds": args.seconds, "warmup": args.warmup,
              "release": str(RELEASE), "snapshot": lab.snapshot()})
        time.sleep(args.warmup)
        emit({"kind": "measure_start", "t": time.time(), "snapshot": lab.snapshot()})

        def submit(event_t, token, meta, error=None):
            if error:
                emit({"kind": "subscription_error", "t": event_t, "error": error})
                return
            if meta in seen:
                return
            seen.add(meta)
            emit({"kind": "event", "t": event_t, "token": token, "metadata_cid": meta})

            def paired():
                order = ["native", "accelerator"] if len(seen) % 2 else ["accelerator", "native"]
                results = {}
                with cf.ThreadPoolExecutor(2) as pair:
                    futs = {}
                    for arm in order:
                        port = lab.ports["native"]["gateway"] if arm == "native" else lab.ports["engine"]["gateway"]
                        futs[pair.submit(measure_chain_full, arm, port, meta, event_t=event_t)] = arm
                    for fut in cf.as_completed(futs):
                        row = fut.result()
                        results[row["arm"]] = row
                emit({"kind": "race", "event_t": event_t, "token": token, "metadata_cid": meta,
                      "submit_order": order, "arms": results})

            futures.append(executor.submit(paired))

        tail_ingress(lab.work / "fetchd.log", time.time() + args.seconds, submit)
        for fut in cf.as_completed(futures, timeout=20):
            fut.result()
        healthy, bad = lab.healthy()
        emit({"kind": "end", "t": time.time(), "healthy": healthy, "bad": bad, "submitted": len(seen), "snapshot": lab.snapshot()})
    finally:
        lab.stop()
        executor.shutdown(wait=False, cancel_futures=True)


if __name__ == "__main__":
    main()
