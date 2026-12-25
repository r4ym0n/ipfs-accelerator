#!/usr/bin/env python3
"""Build R258 historical object input from intake observations.

The probe intentionally uses public HTTP gateways only; it never warms the lab
nodes. Output rows are content-addressed inputs plus independently fetched
SHA-256 references used to detect corruption or cross-arm mismatch.
"""
import argparse
import concurrent.futures as cf
import hashlib
import json
import random
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "services/fetchd/src"))

import fetchd_core as fetchd  # noqa: E402

MAX_METADATA = 1 << 20
MAX_IMAGE = 8 << 20


def observations(path):
    seen_keys = set()
    seen_cids = set()
    for line in Path(path).read_text().splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("type") != "observation" or not row.get("uri"):
            continue
        key = row.get("key") or (row.get("signature", "") + ":" + row.get("mint", ""))
        if key in seen_keys:
            continue
        seen_keys.add(key)
        cid, tail = fetchd.split_ipfs_ref(row["uri"].split("?", 1)[0].split("#", 1)[0])
        if tail or not fetchd.supported_root(cid) or cid in seen_cids:
            continue
        seen_cids.add(cid)
        yield {"mint": row.get("mint", ""), "metadata_cid": cid, "uri": row["uri"]}


def read_gateway(cid, gateways, timeout, limit):
    errors = []
    for base in gateways:
        url = base.rstrip("/") + "/" + cid
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "ipfs-accelerator-r258/0.1"})
            with urllib.request.urlopen(req, timeout=timeout) as res:
                if res.status != 200:
                    errors.append(f"{url}:http_{res.status}")
                    continue
                data = res.read(limit + 1)
                if not data or len(data) > limit:
                    errors.append(f"{url}:size")
                    continue
                return data, res.headers.get("Content-Type", "")
        except urllib.error.HTTPError as exc:
            errors.append(f"http_{exc.code}")
        except (OSError, urllib.error.URLError, TimeoutError) as exc:
            errors.append(f"{type(exc).__name__}")
    raise RuntimeError("gateway_" + "_".join(errors[-2:]) if errors else "gateway")


def probe_once(item, gateways, timeout):
    cid = item["metadata_cid"]
    meta, _ = read_gateway(cid, gateways, timeout, MAX_METADATA)
    try:
        obj = json.loads(meta)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise RuntimeError("invalid_metadata") from exc
    if not isinstance(obj, dict):
        raise RuntimeError("invalid_metadata")
    image_cid, tail = fetchd.split_ipfs_ref(str(obj.get("image") or "").split("?", 1)[0].split("#", 1)[0])
    if tail or not fetchd.supported_root(image_cid):
        raise RuntimeError("non_ipfs_image")
    image, content_type = read_gateway(image_cid, gateways, timeout, MAX_IMAGE)
    if not fetchd.looks_like_image(image, content_type):
        raise RuntimeError("image_format")
    return {
        **item,
        "metadata_sha": hashlib.sha256(meta).hexdigest(),
        "metadata_bytes": len(meta),
        "image_cid": image_cid,
        "image_sha": hashlib.sha256(image).hexdigest(),
        "image_bytes": len(image),
    }


def probe(item, gateways, timeout):
    try:
        return probe_once(item, gateways, timeout)
    except RuntimeError as first:
        if not str(first).startswith("gateway_"):
            raise
        time.sleep(.5)
        try:
            return probe_once(item, gateways, timeout)
        except RuntimeError:
            raise first


def probe_many(candidates, gateways, timeout, workers):
    results = {}
    with cf.ThreadPoolExecutor(workers) as pool:
        pending = {pool.submit(probe, row, gateways, timeout): index for index, row in enumerate(candidates)}
        for job in cf.as_completed(pending):
            index = pending[job]
            try:
                results[index] = job.result()
            except Exception as exc:  # research fixture: classify and continue
                results[index] = exc
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("observations")
    parser.add_argument("output")
    parser.add_argument("--group-size", type=int, default=20)
    parser.add_argument("--scan", type=int, default=180)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=10)
    parser.add_argument("--gateways", default="https://ipfs.filebase.io/ipfs")
    args = parser.parse_args()
    if not 1 <= args.group_size <= 100 or not 1 <= args.scan <= 1000 or not 1 <= args.workers <= 32:
        raise SystemExit("invalid limits")
    gateways = [x.strip() for x in args.gateways.split(",") if x.strip()]
    rows = list(observations(args.observations))
    random.Random(258).shuffle(rows)
    rows = rows[:args.scan]
    need = args.group_size * 3
    selected, rejected = [], {}
    used_images = set()
    started = time.monotonic()
    pos = 0
    probed = 0
    valid = 0
    while len(selected) < need and pos < len(rows):
        missing = need - len(selected)
        size = min(len(rows) - pos, max(missing + 12, args.group_size))
        batch = rows[pos:pos + size]
        pos += size
        probed += len(batch)
        results = probe_many(batch, gateways, args.timeout, args.workers)
        for index, row in enumerate(batch):
            result = results[index]
            if isinstance(result, Exception):
                reason = str(result).split(",", 1)[0] or type(result).__name__
                rejected[reason] = rejected.get(reason, 0) + 1
                continue
            valid += 1
            if result["image_cid"] in used_images:
                rejected["duplicate_image"] = rejected.get("duplicate_image", 0) + 1
                continue
            if len(selected) < need:
                used_images.add(result["image_cid"])
                selected.append(result)
    if len(selected) < need:
        print(json.dumps({"error": "insufficient_objects", "accepted": valid, "selected": len(selected), "needed": need, "probed": probed, "rejected": rejected}, sort_keys=True))
        raise SystemExit(2)
    groups = ("meta", "image", "chain")
    out = []
    for index, row in enumerate(selected):
        row = dict(row)
        row["object_index"] = index + 1
        row["scenario_group"] = groups[index // args.group_size]
        out.append(row)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w") as fh:
        for row in out:
            fh.write(json.dumps(row, sort_keys=True) + "\n")
    summary = {
        "input_rows": len(rows),
        "probed": probed,
        "accepted": valid,
        "selected": len(selected),
        "rejected": rejected,
        "elapsed_s": round(time.monotonic() - started, 3),
        "gateways": gateways,
        "group_size": args.group_size,
    }
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()
