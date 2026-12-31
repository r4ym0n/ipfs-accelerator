#!/usr/bin/env python3
"""R258 isolated paired download-layer benchmark.

A is an independent embedded Kubo. B is an independent embedded Kubo behind the
current accelerator. The harness never uses production services, mounts or
published non-loopback ports.
"""
import argparse
import concurrent.futures as cf
import hashlib
import http.client
import json
import os
from pathlib import Path
import random
import shutil
import socket
import subprocess
import sys
import time
from collections import Counter
from statistics import median

ROOT = Path(__file__).resolve().parents[3]
A_RPC, B_RPC = 30502, 30501
A_GATEWAY, B_KUBO_GATEWAY, B_GATEWAY = 30881, 30880, 28080
PORT_LIST = (A_RPC, B_RPC, A_GATEWAY, B_KUBO_GATEWAY, B_GATEWAY)
CLOCK_TICKS = os.sysconf(os.sysconf_names.get("SC_CLK_TCK", "SC_CLK_TCK"))


def rpc(port, method, data=None, headers=None, timeout=4):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("POST", "/api/v0/" + method, data, headers or {})
        res = conn.getresponse()
        return res.status, res.read(1 << 20)
    finally:
        conn.close()


def rpc_json(port, method, timeout=4):
    status, data = rpc(port, method, timeout=timeout)
    if status != 200:
        return {"error": "http_" + str(status)}
    try:
        return json.loads(data)
    except json.JSONDecodeError:
        return {"error": "invalid_json"}


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=4):
        super().__init__("localhost", timeout=timeout)
        self.unix_path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.unix_path)


def unix_json(path, target, timeout=4):
    conn = UnixHTTPConnection(path, timeout)
    try:
        conn.request("GET", target)
        res = conn.getresponse()
        data = res.read(1 << 20)
        if res.status != 200:
            return {"error": "http_" + str(res.status)}
        return json.loads(data)
    except (OSError, json.JSONDecodeError, http.client.HTTPException) as exc:
        return {"error": type(exc).__name__}
    finally:
        conn.close()


def proc_usage(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        parts = stat[stat.rindex(")") + 2:].split()
        cpu = (int(parts[11]) + int(parts[12])) / CLOCK_TICKS
        rss = 0
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1])
                break
        return {"cpu_s": cpu, "rss_kib": rss}
    except (OSError, ValueError, IndexError):
        return {"cpu_s": 0, "rss_kib": 0}


def wait_tcp(port, timeout=10):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=.3):
                return True
        except OSError:
            time.sleep(.05)
    return False


def check_ports():
    for port in PORT_LIST:
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", port))
            except OSError as exc:
                raise RuntimeError(f"port_busy:{port}") from exc


class Lab:
    def __init__(self, root, work, binary=None):
        self.root = Path(root).resolve()
        self.binary = Path(binary).resolve() if binary else self.root / "bin/acceleratord"
        self.work = Path(work).resolve()
        self.work.mkdir(parents=True, exist_ok=True)
        for role in ("kubo_a", "kubo_b"):
            wd = self.work / role
            if wd.exists():
                shutil.rmtree(wd)
        for artifact in ("engine.sock", "engine.log", "kubo_a.log", "kubo_b.log"):
            try:
                (self.work / artifact).unlink()
            except FileNotFoundError:
                pass
        self.procs = {}
        self.logs = {}
        self.socket = self.work / "engine.sock"

    def start(self):
        check_ports()
        for role, args in (("kubo_a", ["control"]), ("kubo_b", [])):
            wd = self.work / role
            wd.mkdir(exist_ok=True)
            log = open(self.work / f"{role}.log", "w")
            self.logs[role] = log
            self.procs[role] = subprocess.Popen([str(self.root / "bin/ab-kubo"), *args], cwd=wd,
                                                stdout=log, stderr=subprocess.STDOUT)
        if not wait_tcp(A_RPC, 12) or not wait_tcp(B_RPC, 12):
            raise RuntimeError("kubo_start")
        self.check_nodes()
        env = os.environ.copy()
        env.update({
            "ENGINE_PROVIDER_RACE": "1",
            "ENGINE_WARM_HTTP_RACE": "1",
            "ENABLE_UNIXFS_PATHS": "1",
            "ENABLE_DAG_BATCH": "auto",
            "ENABLE_FILEBASE_FALLBACK": "1",
            "ENABLE_LEAF_FALLBACK": "1",
            "ENABLE_DAG_HTTP": "0",
            "GATEWAY_BIND": "127.0.0.1",
            "GATEWAY_FILEBASE_FALLBACK_MS": "1500",
            "GATEWAY_READ_DEADLINE_MS": "5000",
            "GATEWAY_MAX_FILE_MB": "8",
            "IMAGE_PREFETCH_MB": os.environ.get("LAB_IMAGE_PREFETCH_MB", "4"),
            "INTAKE_WANTFEED_ENABLED": "0",
        })
        log = open(self.work / "engine.log", "w")
        self.logs["engine"] = log
        self.procs["engine"] = subprocess.Popen([
            str(self.binary), "-socket", str(self.socket),
            "-kubo", f"http://127.0.0.1:{B_RPC}", "-gateway", f"http://127.0.0.1:{B_KUBO_GATEWAY}",
            "-gateway-port", str(B_GATEWAY)], cwd=self.work, stdout=log, stderr=subprocess.STDOUT, env=env)
        if not wait_tcp(B_GATEWAY, 12):
            raise RuntimeError("engine_start")
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            peers = unix_json(str(self.socket), "/v1/peers")
            rows = peers.get("peers") if isinstance(peers, dict) else None
            if rows and sum(bool(row.get("connected")) for row in rows) >= 2:
                return
            if self.procs["engine"].poll() is not None:
                raise RuntimeError("engine_exit")
            time.sleep(.2)
        raise RuntimeError("engine_peers")

    def check_nodes(self):
        ids = []
        for port in (B_RPC, A_RPC):
            row = rpc_json(port, "id")
            ids.append(row.get("ID"))
        if not all(ids) or ids[0] == ids[1]:
            raise RuntimeError("kubo_identity")
        boundary = "isolated"
        body = (b"--isolated\r\nContent-Disposition: form-data; name=\"file\"; filename=\"probe\"\r\n"
                b"Content-Type: application/octet-stream\r\n\r\nab-isolation-test\r\n--isolated--\r\n")
        status, data = rpc(B_RPC, "block/put?cid-codec=raw&pin=false", body,
                           {"Content-Type": "multipart/form-data; boundary=" + boundary})
        if status != 200:
            raise RuntimeError("kubo_write_probe")
        cid = json.loads(data)["Key"]
        status_b, _ = rpc(B_RPC, "block/stat?offline=true&arg=" + cid)
        status_a, msg = rpc(A_RPC, "block/stat?offline=true&arg=" + cid)
        if status_b != 200 or status_a not in (404, 500) or b"not found" not in msg.lower():
            raise RuntimeError("kubo_isolation")

    def snapshot(self):
        snap = {
            "mono": time.monotonic(),
            "wall": time.time(),
            "kubo_a": {"bw": rpc_json(A_RPC, "stats/bw"), "bitswap": rpc_json(A_RPC, "stats/bitswap")},
            "kubo_b": {"bw": rpc_json(B_RPC, "stats/bw"), "bitswap": rpc_json(B_RPC, "stats/bitswap")},
            "engine": unix_json(str(self.socket), "/v1/peers"),
            "proc": {},
        }
        for name, proc in self.procs.items():
            snap["proc"][name] = proc_usage(proc.pid) if proc.poll() is None else {"exited": proc.returncode}
        try:
            snap["engine_log_offset"] = (self.work / "engine.log").stat().st_size
        except OSError:
            snap["engine_log_offset"] = 0
        return snap

    def metric_text(self):
        conn = UnixHTTPConnection(str(self.socket), timeout=2)
        try:
            conn.request("GET", "/v1/metrics")
            res = conn.getresponse()
            if res.status != 200:
                return ""
            return res.read(1 << 20).decode(errors="replace")
        except (OSError, http.client.HTTPException):
            return ""
        finally:
            conn.close()

    def engine_active(self):
        total = 0.0
        for line in self.metric_text().splitlines():
            if line.startswith("ipfs_accelerator_active{"):
                try:
                    total += float(line.rsplit(" ", 1)[1])
                except (ValueError, IndexError):
                    pass
        return total

    def wantlists(self):
        out = {}
        for name, port in (("kubo_a", A_RPC), ("kubo_b", B_RPC)):
            row = rpc_json(port, "stats/bitswap")
            value = row.get("Wantlist") if isinstance(row, dict) else None
            out[name] = len(value) if isinstance(value, list) else -1
        return out

    def bitswap_marker(self):
        total = 0
        for port in (A_RPC, B_RPC):
            row = rpc_json(port, "stats/bitswap")
            total += number(row, "DataReceived") + number(row, "DataSent")
        row = unix_json(str(self.socket), "/v1/peers").get("bandwidth", {})
        total += number(row, "bitswap_in") + number(row, "bitswap_out")
        return total

    def wait_quiet(self, timeout=10):
        end = time.monotonic() + timeout
        quiet = 0
        last_marker = None
        while time.monotonic() < end:
            wants = self.wantlists()
            active = self.engine_active()
            marker = self.bitswap_marker()
            if active == 0 and all(value == 0 for value in wants.values()) and marker == last_marker:
                quiet += 1
                if quiet >= 4:
                    return {"quiet": True, "active": active, "wantlists": wants, "bitswap_marker": marker}
            else:
                quiet = 0
            last_marker = marker
            time.sleep(.25)
        return {"quiet": False, "active": self.engine_active(), "wantlists": self.wantlists(), "bitswap_marker": self.bitswap_marker()}

    def log_chunk(self, before, after):
        path = self.work / "engine.log"
        try:
            start = int(before.get("engine_log_offset", 0))
            end = int(after.get("engine_log_offset", path.stat().st_size))
            with path.open("rb") as fh:
                fh.seek(start)
                return fh.read(max(0, end - start)).decode(errors="replace")
        except OSError:
            return ""

    def stop(self):
        for proc in reversed(list(self.procs.values())):
            if proc.poll() is None:
                proc.terminate()
        for proc in self.procs.values():
            try:
                proc.wait(8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        for log in self.logs.values():
            log.close()

    def __enter__(self):
        try:
            self.start()
        except Exception:
            self.stop()
            raise
        return self

    def __exit__(self, *_):
        self.stop()


def number(row, *keys):
    for key in keys:
        value = row.get(key) if isinstance(row, dict) else None
        if isinstance(value, (int, float)):
            return float(value)
    return 0.0


def fallback_stats(text):
    rows = []
    for line in text.splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    fallback = [row for row in rows if row.get("msg") == "gateway_fallback"]
    return {
        "fallback_reads": len(fallback),
        "fallback_received_bytes": sum(int(row.get("received") or 0) for row in fallback),
        "fallback_results": dict(Counter(str(row.get("result", "unknown")) for row in fallback)),
    }


def cost_delta(before, after, log_text=""):
    elapsed = max(.001, after["mono"] - before["mono"])
    out = {"elapsed_s": round(elapsed, 3)}
    for arm in ("A", "B"):
        kubo = "kubo_a" if arm == "A" else "kubo_b"
        total_in = number(after[kubo]["bw"], "TotalIn") - number(before[kubo]["bw"], "TotalIn")
        total_out = number(after[kubo]["bw"], "TotalOut") - number(before[kubo]["bw"], "TotalOut")
        kubo_bitswap_in = number(after[kubo]["bitswap"], "DataReceived") - number(before[kubo]["bitswap"], "DataReceived")
        kubo_bitswap_out = number(after[kubo]["bitswap"], "DataSent") - number(before[kubo]["bitswap"], "DataSent")
        bitswap_in = kubo_bitswap_in
        bitswap_out = kubo_bitswap_out
        engine_bitswap_in = 0
        engine_bitswap_out = 0
        cpu = after["proc"][kubo].get("cpu_s", 0) - before["proc"][kubo].get("cpu_s", 0)
        rss = after["proc"][kubo].get("rss_kib", 0)
        if arm == "B":
            eb, ea = before.get("engine", {}).get("bandwidth", {}), after.get("engine", {}).get("bandwidth", {})
            total_in += number(ea, "total_in") - number(eb, "total_in")
            total_out += number(ea, "total_out") - number(eb, "total_out")
            engine_bitswap_in = number(ea, "bitswap_in") - number(eb, "bitswap_in")
            engine_bitswap_out = number(ea, "bitswap_out") - number(eb, "bitswap_out")
            bitswap_in += engine_bitswap_in
            bitswap_out += engine_bitswap_out
            cpu += after["proc"]["engine"].get("cpu_s", 0) - before["proc"]["engine"].get("cpu_s", 0)
            rss += after["proc"]["engine"].get("rss_kib", 0)
        row = {
            "libp2p_total_in_bytes": int(max(0, total_in)),
            "libp2p_total_out_bytes": int(max(0, total_out)),
            "bitswap_data_in_bytes": int(max(0, bitswap_in)),
            "bitswap_data_out_bytes": int(max(0, bitswap_out)),
            "kubo_bitswap_data_in_bytes": int(max(0, kubo_bitswap_in)),
            "kubo_bitswap_data_out_bytes": int(max(0, kubo_bitswap_out)),
            "engine_bitswap_data_in_bytes": int(max(0, engine_bitswap_in)),
            "engine_bitswap_data_out_bytes": int(max(0, engine_bitswap_out)),
            "cpu_s": round(max(0, cpu), 3),
            "rss_kib_end": int(rss),
        }
        if arm == "B":
            row.update(fallback_stats(log_text))
            peer_before = before.get("engine", {}).get("peers") or []
            peer_after = after.get("engine", {}).get("peers") or []
            row["provider_cancels_sent"] = sum(int(peer.get("cancels_sent") or 0) for peer in peer_after) - sum(int(peer.get("cancels_sent") or 0) for peer in peer_before)
        out[arm] = row
    writes = []
    for line in log_text.splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("msg") == "bitswap_writeback":
            writes.append(row)
    ok = [row for row in writes if row.get("write_ok") is True]
    residual = sorted(float(row.get("after_fetch_ms") or 0) for row in writes)
    totals = sorted(float(row.get("total_ms") or 0) for row in writes)
    transfer_bytes = 0
    transfer_blocks = 0
    transfer_ratios = []
    provider_bytes = Counter()
    provider_blocks = Counter()
    for row in writes:
        if "transfers" not in row:
            continue
        flight_bytes = 0
        for peer, transfer in (row.get("transfers") or {}).items():
            if not isinstance(transfer, dict):
                continue
            peer_bytes = int(transfer.get("bytes") or 0)
            peer_blocks = int(transfer.get("blocks") or 0)
            flight_bytes += peer_bytes
            transfer_blocks += peer_blocks
            provider_bytes[str(peer)] += peer_bytes
            provider_blocks[str(peer)] += peer_blocks
        transfer_bytes += flight_bytes
        written = int(row.get("written") or 0)
        if written > 0:
            transfer_ratios.append(flight_bytes / written)
    out["B"].update({
        "writebacks": len(writes),
        "writeback_write_ok": len(ok),
        "writeback_written_bytes": sum(int(row.get("written") or 0) for row in writes),
        "flight_transfer_bytes": transfer_bytes,
        "flight_transfer_blocks": transfer_blocks,
        "flight_transfer_per_written_p50": round(median(transfer_ratios), 3) if transfer_ratios else None,
        "flight_transfer_per_written_p95": round(percentile(transfer_ratios, .95), 3) if transfer_ratios else None,
        "flight_transfer_per_written_mean": round(sum(transfer_ratios) / len(transfer_ratios), 3) if transfer_ratios else None,
        "flight_transfer_per_written_max": round(max(transfer_ratios), 3) if transfer_ratios else None,
        "flight_provider_bytes": dict(provider_bytes),
        "flight_provider_blocks": dict(provider_blocks),
        "writeback_after_fetch_p50_ms": round(median(residual), 2) if residual else None,
        "writeback_after_fetch_p95_ms": round(percentile(residual, .95), 2) if residual else None,
        "writeback_total_p50_ms": round(median(totals), 2) if totals else None,
        "writeback_total_p95_ms": round(percentile(totals, .95), 2) if totals else None,
    })
    out["A"].update({"writebacks": 0, "writeback_write_ok": 0, "writeback_written_bytes": 0})
    return out


def wait_start(start):
    while time.monotonic() < start:
        time.sleep(.0005)


def read_object(port, cid, deadline, start, expected_sha=None, limit=8 << 20):
    row = {"cid": cid}
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=max(2, deadline - time.monotonic() + 1))
    digest = hashlib.sha256()
    size = 0
    try:
        wait_start(start)
        conn.request("GET", "/ipfs/" + cid)
        res = conn.getresponse()
        row["ttfb_ms"] = round((time.monotonic() - start) * 1000, 2)
        row["status"] = res.status
        for key in ("Winner", "Flight", "Bitswap", "Written", "Queue-Ms"):
            value = res.getheader("X-Accelerator-" + key)
            if value:
                row[key.lower().replace("-", "_")] = value
        if res.status != 200:
            res.read(4096)
            raise ValueError("http_" + str(res.status))
        while True:
            if time.monotonic() >= deadline:
                raise TimeoutError
            chunk = res.read1(65536)
            if not chunk:
                break
            size += len(chunk)
            if size > limit:
                raise ValueError("too_large")
            digest.update(chunk)
        if not size:
            raise ValueError("empty")
        row["bytes"] = size
        row["sha"] = digest.hexdigest()
        if expected_sha and row["sha"] != expected_sha:
            raise ValueError("sha_mismatch")
    except TimeoutError:
        row["error"] = "timeout"
    except (OSError, http.client.HTTPException) as exc:
        row["error"] = type(exc).__name__
    except ValueError as exc:
        row["error"] = str(exc)
    finally:
        conn.close()
    row["ms"] = round((time.monotonic() - start) * 1000, 2)
    return row


def measure_direct(arm, obj, cid_key, start, timeout):
    port = A_GATEWAY if arm == "A" else B_GATEWAY
    row = read_object(port, obj[cid_key], start + timeout, start, obj.get(cid_key.replace("cid", "sha")))
    row["arm"] = arm
    return row


def measure_chain(arm, obj, start, timeout):
    port = A_GATEWAY if arm == "A" else B_GATEWAY
    deadline = start + timeout
    out = {"arm": arm, "cid": obj["metadata_cid"]}
    meta = read_object(port, obj["metadata_cid"], deadline, start, obj.get("metadata_sha"), 1 << 20)
    out["meta_ms"] = meta.get("ms")
    out["meta_ttfb_ms"] = meta.get("ttfb_ms")
    out["meta_sha"] = meta.get("sha")
    out["meta_bytes"] = meta.get("bytes")
    for key in ("winner", "flight", "bitswap"):
        if key in meta:
            out["meta_" + key] = meta[key]
    if "error" in meta:
        out.update(stage="meta", error=meta["error"], ms=meta["ms"])
        return out
    # The metadata SHA pins the exact JSON bytes and therefore pins its image
    # reference. Continuing with the prepared image CID avoids an unmeasured
    # second metadata read while preserving the same verified chain input.
    image_start = time.monotonic()
    image = read_object(port, obj["image_cid"], deadline, image_start, obj.get("image_sha"))
    out["image_ms"] = image.get("ms")
    out["image_ttfb_ms"] = image.get("ttfb_ms")
    out["image_sha"] = image.get("sha")
    out["image_bytes"] = image.get("bytes")
    for key in ("winner", "flight", "bitswap"):
        if key in image:
            out["image_" + key] = image[key]
    out["bytes"] = (out.get("meta_bytes") or 0) + (out.get("image_bytes") or 0)
    out["ms"] = round((time.monotonic() - start) * 1000, 2)
    if "error" in image:
        out.update(stage="image", error=image["error"])
    else:
        out["stage"] = "done"
    return out


def measure_pair(obj, scenario, timeout):
    start = time.monotonic() + .08
    with cf.ThreadPoolExecutor(2) as pool:
        jobs = {}
        for arm in ("A", "B"):
            if scenario == "chain":
                jobs[pool.submit(measure_chain, arm, obj, start, timeout)] = arm
            elif scenario == "image":
                jobs[pool.submit(measure_direct, arm, obj, "image_cid", start, timeout)] = arm
            else:
                jobs[pool.submit(measure_direct, arm, obj, "metadata_cid", start, timeout)] = arm
        sample = {"object_index": obj["object_index"], "metadata_cid": obj["metadata_cid"], "image_cid": obj["image_cid"]}
        for job in cf.as_completed(jobs):
            sample[jobs[job]] = job.result()
    return sample


def ordered(obj, scenario, timeout):
    return measure_pair(obj, scenario, timeout)


def percentile(times, ratio):
    if not times:
        return None
    import math
    return times[min(len(times) - 1, math.ceil(ratio * len(times)) - 1)]


def row_sha(row):
    if "image_sha" in row or "meta_sha" in row:
        return (row.get("meta_sha"), row.get("image_sha"))
    return row.get("sha")


def summarize(samples, scenario):
    def stats(arm):
        rows = [sample[arm] for sample in samples if arm in sample]
        ok_rows = [row for row in rows if "error" not in row]
        times = sorted(row["ms"] for row in ok_rows)
        ttfb = sorted(row.get("ttfb_ms", row.get("meta_ttfb_ms", 0)) for row in ok_rows)
        return {
            "ok": len(ok_rows),
            "total": len(rows),
            "success_pct": round(100 * len(ok_rows) / len(rows), 2) if rows else None,
            "within": {str(x): sum(row["ms"] <= x for row in ok_rows) for x in (500, 1000, 3000, 5000)},
            "payload_bytes": sum(int(row.get("bytes") or 0) for row in ok_rows),
            "payload_p50_bytes": round(median(sorted(int(row.get("bytes") or 0) for row in ok_rows)), 2) if ok_rows else None,
            "p50_ms": round(median(times), 2) if times else None,
            "p95_ms": round(percentile(times, .95), 2) if times else None,
            "p99_ms": round(percentile(times, .99), 2) if times else None,
            "ttfb_p50_ms": round(median(ttfb), 2) if ttfb else None,
            "ttfb_p95_ms": round(percentile(ttfb, .95), 2) if ttfb else None,
            "ttfb_p99_ms": round(percentile(ttfb, .99), 2) if ttfb else None,
            "errors": dict(Counter(str(row.get("stage", "object")) + ":" + row["error"] for row in rows if "error" in row)),
        }
    counts = Counter()
    deltas = []
    for sample in samples:
        a, b = sample.get("A", {}), sample.get("B", {})
        if "error" in a or "error" in b:
            counts["failed_both" if "error" in a and "error" in b else "a_only" if "error" in b else "b_only"] += 1
        elif row_sha(a) != row_sha(b):
            counts["mismatch"] += 1
        else:
            delta = a["ms"] - b["ms"]
            deltas.append(delta)
            counts["b_wins" if delta > 1 else "a_wins" if delta < -1 else "ties"] += 1
    winners = Counter()
    flights = Counter()
    for sample in samples:
        row = sample.get("B", {})
        keys = ("winner",) if scenario != "chain" else ("meta_winner", "image_winner")
        for key in keys:
            if row.get(key):
                winners[row[key]] += 1
        keys = ("flight",) if scenario != "chain" else ("meta_flight", "image_flight")
        for key in keys:
            if row.get(key):
                flights[row[key]] += 1
    return {
        "scenario": scenario,
        "tested": len(samples),
        "A": stats("A"),
        "B": stats("B"),
        "paired": dict(counts, both_ok=len(deltas), b_saved_p50_ms=round(median(deltas), 2) if deltas else None,
                       b_saved_mean_ms=round(sum(deltas) / len(deltas), 2) if deltas else None),
        "b_winners": dict(winners),
        "b_flights": dict(flights),
    }


def run_scenarios(lab, objects, outdir, batch, timeout, idle_seconds):
    results = {}
    idle0 = lab.snapshot()
    time.sleep(idle_seconds)
    idle1 = lab.snapshot()
    idle_cost = cost_delta(idle0, idle1, lab.log_chunk(idle0, idle1))
    results["idle"] = idle_cost
    for scenario in ("meta", "image", "chain"):
        rows = [row for row in objects if row["scenario_group"] == scenario]
        random.Random(258).shuffle(rows)
        before = lab.snapshot()
        samples = []
        for index in range(0, len(rows), batch):
            with cf.ThreadPoolExecutor(batch) as pool:
                samples.extend(pool.map(lambda row: ordered(row, scenario, timeout), rows[index:index + batch]))
        quiet = lab.wait_quiet()
        after = lab.snapshot()
        stem = outdir / f"historical-{scenario}.jsonl"
        with stem.open("w") as fh:
            for sample in samples:
                fh.write(json.dumps(sample, sort_keys=True) + "\n")
        results[scenario] = {
            "summary": summarize(samples, scenario),
            "cost": cost_delta(before, after, lab.log_chunk(before, after)),
            "quiet": quiet,
        }
    # Steady-state direct reads use the never-requested counterpart CIDs from
    # the other disjoint groups. This separates long-running engine/provider
    # state from first-flight cold start without reusing cached content.
    # Only metadata has a clean never-requested counterpart here: direct meta
    # reads can legitimately trigger accelerator-side early image prefetch, so
    # meta-group image CIDs are not a clean steady-state image input.
    steady = (
        ("steady_meta", [row for row in objects if row["scenario_group"] == "image"], "meta"),
    )
    for name, rows, measure_as in steady:
        before = lab.snapshot()
        samples = []
        for index in range(0, len(rows), batch):
            with cf.ThreadPoolExecutor(batch) as pool:
                samples.extend(pool.map(lambda row: ordered(row, measure_as, timeout), rows[index:index + batch]))
        quiet = lab.wait_quiet()
        after = lab.snapshot()
        with (outdir / f"historical-{name}.jsonl").open("w") as fh:
            for sample in samples:
                fh.write(json.dumps(sample, sort_keys=True) + "\n")
        results[name] = {"summary": summarize(samples, name), "cost": cost_delta(before, after, lab.log_chunk(before, after)), "quiet": quiet}

    # Hot repeat uses a disjoint small subset after the cold image pass. It is a
    # serving/cache reference, not part of the cold download conclusion.
    hot_rows = [row for row in objects if row["scenario_group"] == "image"][: min(8, len(objects))]
    before = lab.snapshot()
    samples = []
    for index in range(0, len(hot_rows), batch):
        with cf.ThreadPoolExecutor(batch) as pool:
            samples.extend(pool.map(lambda row: ordered(row, "image", timeout), hot_rows[index:index + batch]))
    quiet = lab.wait_quiet()
    after = lab.snapshot()
    with (outdir / "hot-image.jsonl").open("w") as fh:
        for sample in samples:
            fh.write(json.dumps(sample, sort_keys=True) + "\n")
    results["hot_image"] = {"summary": summarize(samples, "hot_image"), "cost": cost_delta(before, after, lab.log_chunk(before, after)), "quiet": quiet}
    return results


def run_live(lab, outdir, seconds, timeout):
    env = os.environ.copy()
    env.pop("AB_ENDPOINTS", None)
    pythonpath = str(ROOT / "services/fetchd/src") + os.pathsep + str(ROOT / "services/field")
    env["PYTHONPATH"] = pythonpath + os.pathsep + env.get("PYTHONPATH", "")
    env.update({
        "IPFS_GATEWAY": f"http://127.0.0.1:{B_KUBO_GATEWAY}",
        "AB_BASELINE": f"http://127.0.0.1:{A_GATEWAY}",
        "GATEWAY_PORT": str(B_GATEWAY),
        "AB_SECONDS": str(seconds),
        "AB_TIMEOUT": str(timeout),
        "AB_DECODE": "1",
        "INTAKE_BSC_FLAP_WSS_ENDPOINT": os.getenv("INTAKE_BSC_FLAP_WSS_ENDPOINT", "wss://bsc-rpc.publicnode.com,wss://bsc.drpc.org"),
    })
    before = lab.snapshot()
    py = ROOT / ".venv/bin/python"
    cmd = [str(py if py.exists() else Path(sys.executable)), str(ROOT / "services/field/ab.py")]
    proc = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    out, _ = proc.communicate(timeout=seconds + 45)
    after = lab.snapshot()
    path = outdir / "live.jsonl"
    path.write_bytes(out)
    rows = []
    summary = None
    for line in out.decode(errors="replace").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        rows.append(row)
        if row.get("event") == "ab_summary":
            summary = row
    return {
        "returncode": proc.returncode,
        "summary": summary,
        "pairs": sum(row.get("event") == "ab_pair" for row in rows),
        "cost": cost_delta(before, after, lab.log_chunk(before, after)),
    }


def load_objects(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--objects", default="runs/r258/objects.jsonl")
    parser.add_argument("--outdir", default="runs/r258")
    parser.add_argument("--mode", choices=("historical", "live", "all"), default="all")
    parser.add_argument("--batch", type=int, default=4)
    parser.add_argument("--timeout", type=float, default=5)
    parser.add_argument("--idle-seconds", type=float, default=10)
    parser.add_argument("--live-seconds", type=int, default=180)
    args = parser.parse_args()
    if not 1 <= args.batch <= 8 or not 1 <= args.timeout <= 10 or not 0 <= args.idle_seconds <= 60:
        raise SystemExit("invalid benchmark limits")
    outdir = Path(args.outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    result = {"mode": args.mode, "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "config": vars(args)}
    if args.mode in ("historical", "all"):
        objects = load_objects(args.objects)
        with Lab(ROOT, outdir / "lab-historical") as lab:
            result["historical"] = run_scenarios(lab, objects, outdir, args.batch, args.timeout, args.idle_seconds)
    if args.mode in ("live", "all"):
        with Lab(ROOT, outdir / "lab-live") as lab:
            result["live"] = run_live(lab, outdir, args.live_seconds, int(args.timeout))
    result["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    (outdir / "summary.json").write_text(json.dumps(result, indent=2, sort_keys=True))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
