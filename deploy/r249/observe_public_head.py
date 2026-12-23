"""R249 companion: poll Pinata's public /head chain and scan the same object shape."""
import concurrent.futures
import json
import sys
import threading
import time

import requests
import importlib.util
from pathlib import Path

obs_path = Path(__file__).with_name("observe_active_perception.py")
spec = importlib.util.spec_from_file_location("r249_obs", obs_path)
obs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(obs)


def run(seconds, outpath):
    obs.OUT = obs.locked_output(outpath)
    stop = threading.Event()
    scanned = set()
    scanned_lock = threading.Lock()
    session = requests.Session()
    session.headers.update({"User-Agent": "ipfs-accelerator-lab/1"})
    end = time.monotonic() + seconds
    seen_heads = set()
    polls = 0
    obs.emit({"kind": "head_start", "t": time.time(), "seconds": seconds})
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        while time.monotonic() < end:
            try:
                response = session.get(obs.IPNI_HOST + "head", timeout=4)
                polls += 1
                if response.status_code != 200:
                    obs.emit({"kind": "head_error", "t": time.time(), "error": "http_" + str(response.status_code)})
                    time.sleep(2)
                    continue
                obj = response.json()
                key = ((obj.get("head") or {}).get("/") or "").strip()
                obs.emit({"kind": "head_poll", "t": time.time(), "head": key,
                          "last_modified": response.headers.get("Last-Modified", "")})
                if key and key not in seen_heads:
                    seen_heads.add(key)
                    pool.submit(obs.scan_ad, key, time.time(), "public-head", {}, stop,
                                scanned, scanned_lock, 0)
            except Exception as exc:
                obs.emit({"kind": "head_error", "t": time.time(), "error": type(exc).__name__})
            time.sleep(1)
        stop.set()
    obs.emit({"kind": "head_end", "t": time.time(), "polls": polls, "unique_heads": len(seen_heads)})
    obs.OUT.close()


if __name__ == "__main__":
    run(int(sys.argv[1]) if len(sys.argv) > 1 else 570,
        sys.argv[2] if len(sys.argv) > 2 else "runs/r249/public-head.jsonl")
