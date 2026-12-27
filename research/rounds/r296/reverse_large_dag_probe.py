#!/usr/bin/env python3
"""Paired cold-download probe for reverse raw-leaf Bitswap scheduling."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time
import urllib.request

AB_KUBO = Path(os.environ.get("R296_AB_KUBO", "/home/ubuntu/repos/ipfs-accelerator/bin/ab-kubo"))
BIN_BASE = Path(os.environ.get("R296_BASE_BIN", "/tmp/r296-bin/acceleratord-base"))
BIN_REVERSE = Path(os.environ.get("R296_REVERSE_BIN", "/tmp/r296-bin/acceleratord-reverse"))
CASES = {
    "QmP499hB4w4spux4NEKQaKjku7YjpKyNDommUU4BHjnsm8": (1910997, "543cab78ff600586e440353e65a008bcfc44b4655f663f2606e8ee5c2d1a0fc2"),
    "QmQ4wt9E5UPkD8HcsHXmEx9p9XJcpM325NxuSJRRftnrKL": (1031172, "33f87f27edf60b2901fdace147f775d2b9a4403cf33f6da70287cfd328ad4d15"),
    "QmRrGicnVsMLzRNBW5XoHNxWidtpLpNygEpVn8sADRCrEw": (1650926, "66e92999a0bf21b632b3bb3446e89a206a99f852a008af3ed76292e68028cd5b"),
    "QmZ9eYTfwNGEuPmveWQdFDJsMEwDdZJxHP4iYDyuSGK45Y": (2638878, "9adcd2d992a9daae99897f3bab66fba536dca8ec302701100971fec936a1c87d"),
    "QmZGKRec1wkdsUFvvGPXUgUmcfwqamm7N2c63JEdX6QJ3a": (1258452, "aec508f44756ae73c354cba788a07fcbaa10aa5c4bd7e58150d8a4fc25fdbabe"),
    "QmamuaKN4KdV3MNms7KVSgksznKwYpth25yUmPP62P2G6y": (1794246, "2b59fc7d636b253db8745d40f30f220c718b2777e00d86f06d54b4f451af0be0"),
    "QmbJXG6i9wNwfkubU5jki4TCKh7JSDy8RVsf3NyEx69WwJ": (1670106, "1e8ff308f48b4112fc85ef1d666becdd7908e6228f8550564c59ca9149929946"),
    "QmcRCjX9TCGDgvPCRBWHkBzSkQtz9u7TqEFWBpDYvPnGSF": (1735928, "988caf5cac231a618728344b70ee1954fad10093706a7712c0f283b4fa6dca2a"),
    "bafybeia4lm3iznogy3aied55p4c3z7x3t4b26mzkpqac5r6fburxydq45a": (1230773, "e5f620bff72e9d24585715962af7e6c9c2642ad4b13eb00a85488c7f80680d5f"),
    "bafybeib6zkvp5doigmsq73qmmhteom3hxjj2xnyowzka7n2hwimma2xhca": (1891355, "d80e70157441fc967addc0772f8f201d467b27a9a8e8cec8fe48d0a47afadf42"),
    "bafybeibcgdqo36kmp22dgfjbrdrvwyv74sj2ea534dm6jvzzf7kys23zce": (3097978, "299bbb460ad2a78c282cac0d0271920357fbe26cdf23f07627e2f98dac93a4da"),
    "bafybeie32pyby7h7i254w3oc6uf5mfkraekme5ybmbxqnikbshsguhygne": (2722020, "8f076495e40955dfaae73a276607ca904d5abac3b9ea1300e619e23f3b27137f"),
    "bafybeifmikrwtx7f2hbujhg7l3hkz6r2l6e562s27dyoewbbk5gibh7nsq": (1187643, "7c321ec21ffc7c3eb0d30825ab301b4ad2f6d365b9ef13f471807d321395caa9"),
    "bafybeihxtlq3vi55xtmspsmjwsvlcw4qayws6hyptnypi7khn2t6bgtxxy": (4188114, "513e22a04b10cdb70096228740fb8203756b89de0e32652300dde13ce66ff4be"),
}

def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_tcp(port, proc, timeout=15):
    end = time.time() + timeout
    while time.time() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"process exited {proc.returncode}")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=.2).close()
            return
        except OSError:
            time.sleep(.05)
    raise TimeoutError(f"port {port}")


def start(argv, cwd, log_path, env):
    cwd.mkdir(parents=True, exist_ok=True)
    log = open(log_path, "w")
    proc = subprocess.Popen([str(x) for x in argv], cwd=cwd, stdout=log, stderr=subprocess.STDOUT, env=env)
    return proc, log


def stop(proc, log):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(4)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    log.close()


def one(work, binary, cid):
    work = Path(work).resolve()
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    rpc, kubo_gateway, engine_port = free_port(), free_port(), free_port()
    env = os.environ.copy()
    env.update({"LAB_PREHEAT_RPC": "1", "LAB_RPC_LISTEN": f"127.0.0.1:{rpc}", "LAB_GATEWAY_LISTEN": f"127.0.0.1:{kubo_gateway}"})
    kubo, kubo_log = start([AB_KUBO], work / "kubo-home", work / "kubo.log", env)
    procs = [(kubo, kubo_log)]
    engine_socket = work / "engine.sock"
    try:
        wait_tcp(rpc, kubo)
        wait_tcp(kubo_gateway, kubo)
        time.sleep(3)
        env = os.environ.copy()
        env.update({
            "ENGINE_PROVIDER_RACE": "1", "ENGINE_PROVIDER_CANCEL": "1", "ENGINE_WARM_HTTP_RACE": "1",
            "IPFS_FALLBACK_GATEWAYS": "" if os.getenv("R296_NO_HTTP") == "1" else "https://ipfs.filebase.io",
            "ENGINE_PUMP_GATEWAY": "" if os.getenv("R296_NO_HTTP") == "1" else "https://pump.mypinata.cloud",
            "ENGINE_FLAP_GATEWAY": "" if os.getenv("R296_NO_HTTP") == "1" else "https://flap.mypinata.cloud",
            "GATEWAY_MAX_FILE_MB": "8", "GATEWAY_READ_DEADLINE_MS": "8000",
            "IMAGE_PREFETCH_MB": "8", "ENABLE_DAG_BATCH": "auto", "ENABLE_UNIXFS_PATHS": "1",
            "ENABLE_FILEBASE_FALLBACK": "1", "INTAKE_WANTFEED_ENABLED": "0",
            "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost",
        })
        engine, engine_log = start([binary, "-socket", engine_socket, "-kubo", f"http://127.0.0.1:{rpc}",
                                    "-gateway", f"http://127.0.0.1:{kubo_gateway}", "-gateway-port", engine_port],
                                   work / "engine-home", work / "engine.log", env)
        procs.append((engine, engine_log))
        wait_tcp(engine_port, engine)
        start_at = time.monotonic()
        status = 0
        body = b""
        error = ""
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{engine_port}/ipfs/{cid}", timeout=10) as res:
                status = res.status
                body = res.read()
        except Exception as exc:
            error = type(exc).__name__ + ":" + str(exc)[:160]
        ms = (time.monotonic() - start_at) * 1000
        expected_bytes, expected_sha = CASES[cid]
        sha = hashlib.sha256(body).hexdigest() if body else ""
        writeback = {}
        try:
            for line in open(work / "engine.log"):
                try:
                    row = json.loads(line)
                except Exception:
                    continue
                if row.get("msg") == "bitswap_writeback" and row.get("cid") == cid:
                    writeback = row
        except FileNotFoundError:
            pass
        return {"cid": cid, "status": status, "ms": round(ms, 2), "bytes": len(body), "sha_ok": sha == expected_sha,
                "size_ok": len(body) == expected_bytes, "error": error,
                "writeback": {k: writeback.get(k) for k in ("peer", "fetch_ms", "transfers", "http_transfers") if k in writeback}}
    finally:
        for proc, log in reversed(procs):
            stop(proc, log)


def main():
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("runs/r296/reverse-probe")
    if out.exists() and any(out.iterdir()):
        raise SystemExit(f"output directory already contains recorded evidence: {out}")
    out.mkdir(parents=True, exist_ok=True)
    repetitions = int(os.environ.get("R296_REPETITIONS", "2"))
    cid_list = list(CASES)
    if os.environ.get("R296_REVERSE_CASES") == "1":
        cid_list.reverse()
    if os.environ.get("R296_CID"):
        cid_list = [os.environ["R296_CID"]]
    if os.environ.get("R296_CIDS"):
        wanted = set(os.environ["R296_CIDS"].split(","))
        cid_list = [cid for cid in cid_list if cid in wanted]
    results = []
    pair = 0
    for cid_index, cid in enumerate(cid_list):
        for rep in range(repetitions):
            arms = ["base", "reverse"] if (rep + cid_index) % 2 == 0 else ["reverse", "base"]
            for arm in arms:
                pair += 1
                binary = BIN_BASE if arm == "base" else BIN_REVERSE
                row = one(out / f"case-{pair}", binary, cid)
                row.update({"arm": arm, "rep": rep, "pair": pair, "t": time.time()})
                results.append(row)
                print(json.dumps(row, sort_keys=True), flush=True)
                with open(out / "results.jsonl", "a") as f:
                    f.write(json.dumps(row, sort_keys=True) + "\n")
    print(out / "results.jsonl")


if __name__ == "__main__":
    main()
