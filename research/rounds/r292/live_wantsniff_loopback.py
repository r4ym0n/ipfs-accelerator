#!/usr/bin/env python3
"""R292 live paired test for loopback wantsniff cache peering.

One or more isolated wantsniff instances warm up on the public bitswap mesh.
The union accelerator then peers to them over loopback as ordinary bitswap
peers; baseline does not. Both arms use independent embedded online Kubo nodes
and the same fresh PumpDev events. No production service or node is touched.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import time

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("r290_live", ROOT / "research/rounds/r290/live_extra_gateway.py")
r290 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r290)

HOT_PEERS = ",".join([
    "12D3KooWQfo2Ki9NRwaoi4pnPRKJU72DZeWU9uRzAR5qbYPmJVmL",
    "12D3KooWHwesb4R5y6H4zFvisauKh3gt4LHKTbpKXoaSkh6CJn7B",
    "12D3KooWMWTgKkzWcQH3PkoWLii2Q69nFPQjBWVTHYxhYZ9ZT4qZ",
    "12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ",
    "12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx",
    "12D3KooWQ85aSCFwFkByr5e3pUCQeuheVhobVxGSSs1DrRQHGv1t",
    "12D3KooWRwUwXWzdDeRwADVN745RLMev9PwxrTzgegLw7KQoP1tx",
    "12D3KooWSadKHjQJCKvbYPMyVc9VMkD2Z3VrahgjXqGdgxQKWHz6",
])


def free_port():
    import socket
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class Sniffer:
    def __init__(self, index, work, binary):
        self.index = index
        self.work = Path(work).resolve()
        self.work.mkdir(parents=True, exist_ok=True)
        self.port = free_port()
        self.key_path = self.work / "wantsniff.key"
        self.out = open(self.work / "validated.ndjson", "w")
        self.err = open(self.work / "wantsniff.err", "w")
        env = os.environ.copy()
        env.update({
            "SNIFF_PORT": str(self.port),
            "WANTSNIFF_KEY_PATH": str(self.key_path),
            "WANTSNIFF_HOT_PEERS": os.environ.get("R292_HOT_PEERS", HOT_PEERS),
            "WANTSNIFF_SERVE_ENABLED": "1",
            "WANTSNIFF_FETCH_ENABLED": "1",
        })
        self.proc = subprocess.Popen([str(Path(binary).resolve())], cwd=self.work, stdout=self.out,
                                     stderr=self.err, env=env, start_new_session=True)
        self.peer_id = self.wait_peer_id()

    def wait_peer_id(self, timeout=10):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.proc.poll() is not None:
                raise RuntimeError("wantsniff_exit")
            try:
                for line in (self.work / "wantsniff.err").read_text(errors="replace").splitlines():
                    if "peer id:" in line:
                        return line.split("peer id:", 1)[1].strip().split()[0]
            except OSError:
                pass
            time.sleep(.1)
        raise RuntimeError("wantsniff_peer_id_timeout")

    @property
    def multiaddr(self):
        return f"/ip4/127.0.0.1/tcp/{self.port}/p2p/{self.peer_id}"

    def stats(self):
        row = {"peer_id": self.peer_id, "multiaddr": self.multiaddr, "running": self.proc.poll() is None}
        try:
            row["validated_rows"] = sum(1 for _ in open(self.work / "validated.ndjson"))
        except OSError:
            row["validated_rows"] = 0
        try:
            lines = (self.work / "wantsniff.err").read_text(errors="replace").splitlines()
            row["last_serve_stats"] = next((x for x in reversed(lines) if "serve-stats:" in x), "")
        except OSError:
            row["last_serve_stats"] = ""
        return row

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
        self.out.close()
        self.err.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--warmup", type=int, default=600)
    parser.add_argument("--sniffers", type=int, default=1)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--binary", default=str(ROOT / "runs/r292/bin/acceleratord-main"))
    parser.add_argument("--wantsniff-binary", default=str(ROOT / "runs/r292/bin/wantsniff-main"))
    parser.add_argument("--out", default=str(ROOT / "runs/r292/live-loopback"))
    args = parser.parse_args()
    if not 1 <= args.sniffers <= 3:
        raise SystemExit("--sniffers must be 1..3 to stay within engine peer budget")
    work = Path(args.out).resolve()
    if work.exists() and any(work.iterdir()):
        raise SystemExit(f"output directory already contains recorded evidence: {work}")
    work.mkdir(parents=True, exist_ok=True)
    sniffers = [Sniffer(i, work / f"sniffer-{i}", args.wantsniff_binary) for i in range(args.sniffers)]
    meta = {"kind": "sniffers", "t": time.time(), "warmup": args.warmup,
            "instances": [s.stats() for s in sniffers]}
    with open(work / "sniffers.json", "w") as fh:
        json.dump(meta, fh, indent=2, sort_keys=True)
    os.environ["R290_UNION_EXTRA_PEERS"] = ",".join(s.multiaddr for s in sniffers)
    os.environ["R290_EXTRA_GATEWAY"] = "0"
    try:
        time.sleep(args.warmup)
        warmup = {"kind": "sniffers_warmup_end", "t": time.time(), "instances": [s.stats() for s in sniffers]}
        with open(work / "sniffers-warmup.json", "w") as fh:
            json.dump(warmup, fh, indent=2, sort_keys=True)
        class Args:
            seconds = args.seconds
            workers = args.workers
            old_binary = str(Path(args.binary).resolve())
            new_binary = str(Path(args.binary).resolve())
            out = args.out
        r290.mod.Arm = r290.KuboArm
        r290.mod.get_json = r290.kubo_stats_json
        r290.mod.run(Args)
    finally:
        end = {"kind": "sniffers_end", "t": time.time(), "instances": [s.stats() for s in sniffers]}
        with open(work / "sniffers-end.json", "w") as fh:
            json.dump(end, fh, indent=2, sort_keys=True)
        for s in sniffers:
            s.stop()


if __name__ == "__main__":
    main()
