#!/usr/bin/env python3
"""R290 live paired test for an additional trustless HTTP network lane.

The event/race driver is shared with R278. This file only replaces each arm's
memory-only fake Kubo with an isolated embedded Kubo that has real direct
Pinata/WN6 connectivity, so `cat` without offline=true can act as an
independent network retrieval lane.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("live_union", ROOT / "research/rounds/r278/live_transport_union.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def wait_kubo_rpc(port, proc, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError("kubo_exit")
        try:
            req = urllib.request.Request(f"http://127.0.0.1:{port}/api/v0/id", data=b"", method="POST")
            with urllib.request.urlopen(req, timeout=1) as res:
                if res.status == 200:
                    return
        except Exception:
            pass
        time.sleep(0.1)
    raise RuntimeError("kubo_ready")


class KuboArm(mod.Arm):
    def __init__(self, name, work, binary):
        self.name = name
        self.work = Path(work)
        self.work.mkdir(parents=True, exist_ok=True)
        self.kubo_dir = self.work / "kubo-repo"
        self.kubo_dir.mkdir(parents=True, exist_ok=True)
        self.port = mod.free_port()
        kubo_gateway_port = mod.free_port()
        self.kubo_log = open(self.work / "kubo.log", "w")
        env = os.environ.copy()
        env.update({
            "LAB_PREHEAT_RPC": "1",
            "LAB_RPC_LISTEN": f"127.0.0.1:{self.port}",
            "LAB_GATEWAY_LISTEN": f"127.0.0.1:{kubo_gateway_port}",
        })
        self.kubo_proc = subprocess.Popen([str(ROOT / "bin/ab-kubo")], cwd=self.kubo_dir,
                                          stdout=self.kubo_log, stderr=subprocess.STDOUT, env=env)
        wait_kubo_rpc(self.port, self.kubo_proc)
        # ab-kubo dials the direct Pinata/WN6 peers two seconds after startup.
        # Both arms get the same warm-up before events are accepted.
        time.sleep(3)

        self.socket = self.work / "engine.sock"
        self.log = open(self.work / "engine.log", "w")
        env = os.environ.copy()
        env.update({
            "INTAKE_WANTFEED_ENABLED": "0",
            "ENGINE_PROVIDER_RACE": "1",
            "ENGINE_PROVIDER_CANCEL": "1",
            "ENGINE_WARM_HTTP_RACE": "1",
            "ENABLE_DAG_BATCH": "auto",
            "ENABLE_UNIXFS_PATHS": "0",
            "IPFS_FALLBACK_GATEWAYS": "https://ipfs.filebase.io,https://gateway.pinata.cloud" if name == "baseline" or os.environ.get("R290_EXTRA_GATEWAY") != "1" else "https://ipfs.filebase.io,https://gateway.pinata.cloud,https://trustless-gateway.link",
            "ENGINE_PUMP_GATEWAY": "https://pump.mypinata.cloud",
            "ENGINE_FLAP_GATEWAY": "https://flap.mypinata.cloud",
        })
        env.pop("ACCELERATOR_DYNAMIC_PEERS", None)
        env.pop("ACCELERATOR_OBSERVE_PEERS", None)
        env.pop("ACCELERATOR_EXTRA_PEERS", None)
        if name == "union" and os.environ.get("R290_FILEBASE_PEER") == "1":
            env["ACCELERATOR_EXTRA_PEERS"] = "/dns4/bitswap.filebase.io/tcp/443/wss/p2p/12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH"
        if name == "union" and os.environ.get("R290_WPT_PEER") == "1":
            env["ACCELERATOR_EXTRA_PEERS"] = "/ip4/47.242.200.4/tcp/4001/p2p/12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx"
        if name == "union" and os.environ.get("R290_UNION_EXTRA_PEERS"):
            env["ACCELERATOR_EXTRA_PEERS"] = os.environ["R290_UNION_EXTRA_PEERS"]
        self.gateway_port = mod.free_port()
        self.proc = subprocess.Popen([
            str(binary), "-socket", str(self.socket), "-kubo", f"http://127.0.0.1:{self.port}",
            "-gateway", f"http://127.0.0.1:{kubo_gateway_port}", "-gateway-port", str(self.gateway_port),
        ], cwd=self.work, stdout=self.log, stderr=subprocess.STDOUT, env=env)

    def close(self):
        if self.proc.poll() is None:
            self.proc.terminate()
        try:
            self.proc.wait(8)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.log.close()
        if self.kubo_proc.poll() is None:
            self.kubo_proc.terminate()
        try:
            self.kubo_proc.wait(8)
        except subprocess.TimeoutExpired:
            self.kubo_proc.kill()
            self.kubo_proc.wait()
        self.kubo_log.close()


def kubo_stats_json(port, path, timeout=3):
    if path != "/lab/stats":
        return None
    try:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api/v0/stats/bw", data=b"", method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as res:
            return json.loads(res.read().decode())
    except Exception:
        return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--old-binary", default=str(ROOT / "runs/r290/bin/acceleratord-main"))
    parser.add_argument("--new-binary", default=str(ROOT / "runs/r290/bin/acceleratord-main"))
    parser.add_argument("--out", default=str(ROOT / "runs/r290/live-extra-gateway"))
    args = parser.parse_args()
    out = Path(args.out).resolve()
    if out.exists() and any(out.iterdir()):
        raise SystemExit(f"output directory already contains recorded evidence: {out}")
    mod.Arm = KuboArm
    mod.get_json = kubo_stats_json
    mod.run(args)


if __name__ == "__main__":
    main()
