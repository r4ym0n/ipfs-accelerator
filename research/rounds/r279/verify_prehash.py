#!/usr/bin/env python3
"""Verify whether live Pump/Pinata image CIDs can be precomputed locally.

Input rows are R277 observations.  The script downloads a deterministic codec-
stratified sample of validated image CIDs, then compares each object against
standard UnixFS importer layouts using the Go helper in this directory.
"""
import argparse
import concurrent.futures
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "services/fetchd/src"))
import fetchd_core as f  # noqa: E402

CID_RE = re.compile(r"(?:ipfs/|ipfs://)(Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{20,})")
GATEWAYS = (
    "https://pump.mypinata.cloud/ipfs/{cid}",
    "https://ipfs.filebase.io/ipfs/{cid}",
)


def cid_key(cid):
    return f.cid_identity_key(cid)


def image_cid(ref):
    if not isinstance(ref, str):
        return ""
    cid, path = f.split_ipfs_ref(ref)
    if cid and not path:
        return cid
    match = CID_RE.search(ref)
    return match.group(1) if match else ""


def collect(inputs):
    rows = {}
    for name in inputs:
        with open(name) as handle:
            for line in handle:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if row.get("type") != "image_cid" or not row.get("validated"):
                    continue
                cid = image_cid(row.get("image"))
                if not cid:
                    continue
                item = rows.setdefault(cid, {
                    "cid": cid,
                    "metadata_cids": set(),
                    "arms": set(),
                    "inputs": set(),
                })
                item["metadata_cids"].add(row.get("cid") or "")
                item["arms"].add(row.get("arm") or "")
                item["inputs"].add(Path(name).name)
    out = []
    for item in rows.values():
        parsed = f.decode_cid(item["cid"])
        if not parsed:
            continue
        codec, _mh, _digest = parsed
        item["codec"] = codec
        item["identity"] = cid_key(item["cid"])
        item["metadata_count"] = len(item["metadata_cids"])
        item["arms"] = sorted(item["arms"])
        item["inputs"] = sorted(item["inputs"])
        del item["metadata_cids"]
        out.append(item)
    return sorted(out, key=lambda row: row["cid"])


def collect_ipni_images(inputs):
    seen = {}
    for name in inputs:
        with open(name) as handle:
            for line in handle:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if row.get("type") != "ipni_image" or not row.get("image_cid"):
                    continue
                cid = cid_key(row["image_cid"])
                if not cid:
                    continue
                item = seen.setdefault(cid, {"count": 0, "kinds": set(), "inputs": set()})
                item["count"] += 1
                item["kinds"].add(row.get("image_block_kind") or "")
                item["inputs"].add(Path(name).name)
    return {
        cid: {
            "count": item["count"],
            "kinds": sorted(item["kinds"]),
            "inputs": sorted(item["inputs"]),
        }
        for cid, item in seen.items()
    }


def evenly(rows, limit):
    if limit <= 0 or len(rows) <= limit:
        return rows
    if limit == 1:
        return [rows[0]]
    indexes = sorted({round(i * (len(rows) - 1) / (limit - 1)) for i in range(limit)})
    return [rows[i] for i in indexes]


def download_one(item, object_dir, timeout, max_bytes):
    cid = item["cid"]
    path = object_dir / cid
    if path.exists() and path.stat().st_size:
        return {**item, "path": str(path), "download_bytes": path.stat().st_size, "download_gateway": "cache"}
    errors = []
    for template in GATEWAYS:
        url = template.format(cid=cid)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "ipfs-accelerator-r279/1.0"})
            started = time.monotonic()
            with urllib.request.urlopen(req, timeout=timeout) as response:
                body = response.read(max_bytes + 1)
            if not body or len(body) > max_bytes:
                errors.append((url, "size_limit"))
                continue
            tmp = path.with_suffix(".tmp")
            tmp.write_bytes(body)
            tmp.replace(path)
            return {
                **item,
                "path": str(path),
                "download_bytes": len(body),
                "download_gateway": url.split("/ipfs/")[0],
                "download_ms": round((time.monotonic() - started) * 1000, 3),
            }
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            errors.append((url, type(exc).__name__))
    return {**item, "download_error": ";".join(f"{url}:{err}" for url, err in errors)}


def percentile(values, pct):
    values = sorted(values)
    if not values:
        return None
    index = min(len(values) - 1, int((len(values) - 1) * pct / 100 + 0.5))
    return values[index]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("inputs", nargs="+")
    parser.add_argument("--output", default="runs/r279")
    parser.add_argument("--hasher", default="/tmp/hash_unixfs_r279")
    parser.add_argument("--max-per-codec", type=int, default=100)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=15)
    parser.add_argument("--max-bytes", type=int, default=5 * 1024 * 1024)
    args = parser.parse_args()

    output = Path(args.output)
    object_dir = output / "objects"
    object_dir.mkdir(parents=True, exist_ok=True)
    rows = collect(args.inputs)
    ipni_seen = collect_ipni_images(args.inputs)
    for row in rows:
        row["ipni_image_seen"] = row["identity"] in ipni_seen
        row["ipni_image_count"] = ipni_seen.get(row["identity"], {}).get("count", 0)
    grouped = {}
    for row in rows:
        grouped.setdefault(row["codec"], []).append(row)
    sample = []
    for codec in sorted(grouped):
        sample.extend(evenly(grouped[codec], args.max_per_codec))
    sample.sort(key=lambda row: row["cid"])

    started = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        downloaded = list(pool.map(lambda row: download_one(row, object_dir, args.timeout, args.max_bytes), sample))

    sample_path = output / "sample.jsonl"
    with sample_path.open("w") as handle:
        for row in downloaded:
            handle.write(json.dumps(row, sort_keys=True) + "\n")

    ok = [row for row in downloaded if row.get("path")]
    manifest_path = output / "manifest.jsonl"
    with manifest_path.open("w") as handle:
        for row in ok:
            handle.write(json.dumps({"id": row["cid"], "cid": row["cid"], "path": row["path"]}) + "\n")

    hash_path = output / "hash-results.jsonl"
    if ok:
        with hash_path.open("wb") as handle:
            subprocess.run([args.hasher, str(manifest_path)], check=True, stdout=handle)
    else:
        hash_path.write_bytes(b"")

    hash_rows = [json.loads(line) for line in hash_path.open()] if hash_path.stat().st_size else []
    source_by_cid = {item["cid"]: item for item in ok}
    result_path = output / "prehash-results.jsonl"
    with result_path.open("w") as handle:
        for row in hash_rows:
            source = source_by_cid.get(row["cid"], {})
            merged = {**source, **row}
            merged["actual_codec"] = f.decode_cid(row["cid"])[0]
            merged["exact_candidates"] = sorted(name for name, hit in row.get("candidates", {}).items() if hit)
            merged["precomputable"] = bool(merged["exact_candidates"])
            handle.write(json.dumps(merged, sort_keys=True) + "\n")

    by_codec = {}
    for row in hash_rows:
        codec = f.decode_cid(row["cid"])[0]
        item = by_codec.setdefault(str(codec), {"sample": 0, "precomputable": 0, "candidates": {}, "sizes": []})
        item["sample"] += 1
        item["sizes"].append(row.get("size") or 0)
        hits = [name for name, hit in row.get("candidates", {}).items() if hit]
        if hits:
            item["precomputable"] += 1
        for name in hits:
            item["candidates"][name] = item["candidates"].get(name, 0) + 1
    for item in by_codec.values():
        item["size_p50"] = percentile(item.pop("sizes"), 50)

    layout_reuse = {}
    layout_fresh = {}
    merged_rows = []
    for row in hash_rows:
        source = source_by_cid.get(row["cid"], {})
        hits = sorted(name for name, hit in row.get("candidates", {}).items() if hit)
        codec = str(f.decode_cid(row["cid"])[0])
        label = "+".join(hits) or "none"
        reused = str(bool(source.get("metadata_count", 0) > 1))
        bucket = layout_reuse.setdefault(codec, {}).setdefault(reused, {})
        bucket[label] = bucket.get(label, 0) + 1
        fresh = str(bool(source.get("ipni_image_seen")))
        bucket = layout_fresh.setdefault(codec, {}).setdefault(fresh, {})
        bucket[label] = bucket.get(label, 0) + 1
        merged_rows.append((row, hits))

    estimated = {}
    raw_count = len(grouped.get(85, []))
    pb_count = len(grouped.get(112, []))
    pb_hashed = [row for row, _hits in merged_rows if f.decode_cid(row["cid"])[0] == 112]
    pb_v1_raw = sum(1 for row, hits in merged_rows if f.decode_cid(row["cid"])[0] == 112 and "unixfs_v1_raw_leaves" in hits)
    if pb_hashed:
        pb_share = pb_v1_raw / len(pb_hashed)
        estimated["unixfs_v1_raw_leaves_population_ratio"] = round((raw_count + pb_count * pb_share) / len(rows), 6) if rows else 0
        estimated["dagpb_unixfs_v1_raw_leaves_sample_ratio"] = round(pb_share, 6)
        estimated["note"] = "codec-stratified estimate over input population; treats lexicographically even CID sample as approximately random"

    failures = [row for row in downloaded if not row.get("path")]
    mismatch = [row["cid"] for row in hash_rows if not any(row.get("candidates", {}).values())]
    summary = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "inputs": [str(Path(name)) for name in args.inputs],
        "unique_cids": len(rows),
        "input_codec_counts": {str(codec): len(items) for codec, items in grouped.items()},
        "sampled": len(sample),
        "downloaded": len(ok),
        "download_failed": len(failures),
        "hashed": len(hash_rows),
        "precomputable": sum(1 for row in hash_rows if any(row.get("candidates", {}).values())),
        "ipni_image_seen": sum(1 for row in hash_rows if source_by_cid.get(row["cid"], {}).get("ipni_image_seen")),
        "by_codec": by_codec,
        "layout_by_codec_reused": layout_reuse,
        "layout_by_codec_ipni_seen": layout_fresh,
        "estimated": estimated,
        "mismatch_cids": mismatch[:100],
        "download_errors": failures[:100],
        "elapsed_ms": round((time.monotonic() - started) * 1000, 3),
    }
    if hash_rows:
        summary["precomputable_ratio"] = round(summary["precomputable"] / len(hash_rows), 6)
    (output / "prehash-analysis.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()
