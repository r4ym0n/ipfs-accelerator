"""Fetch verified CARs for R252 image roots and map DAG member blocks."""
import concurrent.futures
import json
import os
import sys

import requests

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")
import fetchd  # noqa: E402

GATEWAYS = [
    "https://ipfs.filebase.io/ipfs/{cid}?format=car",
    "https://gateway-v3.pinata.cloud/ipfs/{cid}?format=car",
]
MAX_CAR_BYTES = 32 << 20


def block_key(parsed):
    codec, code, digest = parsed
    return f"{codec}:{code}:{digest.hex()}"


def fetch_car(cid):
    session = requests.Session()
    session.headers.update({"User-Agent": "ipfs-accelerator-lab/1"})
    for url in GATEWAYS:
        try:
            response = session.get(url.format(cid=cid), timeout=(2, 12), stream=True)
            body = b""
            if response.status_code == 200:
                chunks = []
                size = 0
                for chunk in response.iter_content(1 << 20):
                    chunks.append(chunk)
                    size += len(chunk)
                    if size > MAX_CAR_BYTES:
                        break
                body = b"".join(chunks) if size <= MAX_CAR_BYTES else b""
            response.close()
        except Exception:
            continue
        want = fetchd.decode_cid(cid)
        if body and want and fetchd.verify_car(body, want) == "":
            try:
                blocks = fetchd.car_blocks(body)
            except ValueError:
                continue
            return {"cid": cid, "status": "ok", "bytes": len(body), "blocks": sorted(block_key(x[0]) for x in blocks)}
    return {"cid": cid, "status": "failed"}


def main():
    if len(sys.argv) != 3:
        raise SystemExit("usage: map_image_dags.py want-analysis.json dag-map.json")
    analysis = json.load(open(sys.argv[1], encoding="utf-8"))
    cids = sorted({h["target_cid"] for h in analysis.get("hits", []) if h.get("role") == "image"})
    out = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(fetch_car, cid): cid for cid in cids}
        for future in concurrent.futures.as_completed(futures):
            item = future.result()
            out[item["cid"]] = item
    with open(sys.argv[2], "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, sort_keys=True)
        f.write("\n")
    print(json.dumps({"images": len(cids), "ok": sum(x["status"] == "ok" for x in out.values())}, sort_keys=True))


if __name__ == "__main__":
    main()
