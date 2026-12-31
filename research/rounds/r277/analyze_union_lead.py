#!/usr/bin/env python3
"""Analyze R277 union of IPNI-probed and chain-triggered validated image CIDs."""
import argparse
import json
import os
import sys
from collections import Counter

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/research/rounds/r275")

sys.path.insert(0, ROOT + "/services/fetchd/src")
from fetchd_core import cid_identity_key, split_ipfs_ref  # noqa: E402
from analyze_image_lead import dist, load, metadata_identity  # noqa: E402


def valid_ns(row):
    return row.get("validated_mono_ns") if row.get("validated") and row.get("validated_mono_ns") else 0


def root_image_identity(row):
    image_cid, image_path = split_ipfs_ref(row.get("image") or "")
    if not image_cid or image_path:
        return ""
    return cid_identity_key(image_cid)


def analyze(path, warmup=10, target_ms=500):
    rows, start, end, items, images, source_events = load(path)
    ipni_images = {}
    for row in rows:
        if row.get("type") != "ipni_image" or not row.get("image_identity"):
            continue
        identity = row["image_identity"]
        if not row.get("mono_ns"):
            continue
        old = ipni_images.get(identity)
        if old is None or row["mono_ns"] < old["mono_ns"]:
            ipni_images[identity] = row
    first_pumpdev = {}
    public_by_mint = {}
    for row in rows:
        if row.get("type") != "observation" or not row.get("mono_ns"):
            continue
        _, identity = metadata_identity(row.get("uri"))
        if not identity:
            continue
        source = row.get("source") or ""
        if source == "pumpdev":
            old = first_pumpdev.get(identity)
            if old is None or row["mono_ns"] < old["mono_ns"]:
                first_pumpdev[identity] = row
        elif source == "solana-logs-public":
            key = (identity, row.get("mint") or "")
            if row["mono_ns"] < public_by_mint.get(key, float("inf")):
                public_by_mint[key] = row["mono_ns"]
    start_ns = start.get("mono_ns") or 0
    warm_ns = start_ns + warmup * 1e9 if start_ns else 0
    denominator = []
    for item in items.values():
        pump_t = item["sources"].get("pumpdev")
        if pump_t and (not warm_ns or pump_t >= warm_ns):
            denominator.append(item)

    out_rows = []
    for item in sorted(denominator, key=lambda x: x["sources"]["pumpdev"]):
        identity = item["identity"]
        pump_t = item["sources"]["pumpdev"]
        event_mint = (first_pumpdev.get(identity) or {}).get("mint") or ""
        public_t = public_by_mint.get((identity, event_mint), 0)
        chain = images.get((identity, "accelerated"), {})
        ipni = images.get((identity, "ipni"), {})
        pumpdev_image = images.get((identity, "pumpdev"), {})
        public_image = images.get((identity, "public-ws"), {})
        chain_image_identity = root_image_identity(chain)
        ipni_image_identity = root_image_identity(ipni)
        image_identity = chain_image_identity or ipni_image_identity
        if not image_identity:
            for oracle in (pumpdev_image, public_image):
                if valid_ns(oracle):
                    image_identity = root_image_identity(oracle)
                    if image_identity:
                        break
        ipni_image = ipni_images.get(image_identity, {}) if image_identity else {}
        candidates = []
        cid_candidates = []
        for arm, row, image_id in (("chain", chain, chain_image_identity), ("ipni", ipni, ipni_image_identity)):
            ns = valid_ns(row)
            if ns and image_id:
                candidates.append((ns, arm, row))
                cid_candidates.append((ns, arm, row))
        ipni_image_ns = ipni_image.get("mono_ns") or 0
        if ipni_image_ns:
            cid_candidates.append((ipni_image_ns, "ipni-image", ipni_image))
        cid_candidates.sort()
        union_cid_ns, union_cid_arm, union_cid_row = (
            cid_candidates[0] if cid_candidates else (0, "", {}))
        candidates.sort()
        union_ns, union_arm, union_row = candidates[0] if candidates else (0, "", {})
        row = {
            "metadata_identity": identity,
            "cid": item["cid"],
            "mint_count": len([x for x in item["mints"] if x]),
            "observations": item["observations"],
            "first_chain_source": item["first_source"],
            "pumpdev_mono_ns": pump_t,
            "public_mono_ns": public_t,
            "first_chain_observation_before_pumpdev_ms": round((pump_t - item["first_mono_ns"]) / 1e6, 3),
            "chain_validated": bool(valid_ns(chain)),
            "ipni_validated": bool(valid_ns(ipni)),
            "union_validated": bool(union_ns),
            "union_arm": union_arm,
            "ipni_image_candidate": bool(ipni_image_ns),
            "ipni_image_prefix_verified": bool(ipni_image.get("image_prefix_verified")),
            "union_cid": bool(union_cid_ns),
            "union_cid_arm": union_cid_arm,
        }
        for name, arm_row, image_id in (("chain", chain, chain_image_identity), ("ipni", ipni, ipni_image_identity)):
            ns = valid_ns(arm_row)
            if ns:
                row[name + "_validated_mono_ns"] = ns
                row[name + "_fetch_ms"] = round(arm_row.get("total_ms", 0), 3)
                row[name + "_transport"] = arm_row.get("transport") or ""
                if image_id:
                    row[name + "_before_pumpdev_ms"] = round((pump_t - ns) / 1e6, 3)
                    if public_t:
                        row[name + "_before_public_ms"] = round((public_t - ns) / 1e6, 3)
            elif arm_row:
                row[name + "_error"] = arm_row.get("error") or arm_row.get("transport_error") or "missing"
        if ipni_image_ns:
            row["ipni_image_before_pumpdev_ms"] = round((pump_t - ipni_image_ns) / 1e6, 3)
            if public_t:
                row["ipni_image_before_public_ms"] = round((public_t - ipni_image_ns) / 1e6, 3)
        if union_ns:
            row["union_before_pumpdev_ms"] = round((pump_t - union_ns) / 1e6, 3)
            if public_t:
                row["union_before_public_ms"] = round((public_t - union_ns) / 1e6, 3)
        if union_cid_ns:
            row["union_cid_before_pumpdev_ms"] = round((pump_t - union_cid_ns) / 1e6, 3)
            if public_t:
                row["union_cid_before_public_ms"] = round((public_t - union_cid_ns) / 1e6, 3)
        out_rows.append(row)

    def values(name):
        return [r[name] for r in out_rows if isinstance(r.get(name), (int, float))]

    def hits(name):
        return sum(1 for r in out_rows if isinstance(r.get(name), (int, float)) and r[name] >= target_ms)

    n = len(out_rows)

    def hit(name):
        return {"count": hits(name), "denominator": n, "ratio": round(hits(name) / n, 4) if n else None}

    probe_rows = [r for r in rows if r.get("type") == "ipni_probe"]
    entry_first = {}
    for row in rows:
        if row.get("type") == "ipni_entry" and row.get("mh") and row.get("scan_mono_ns"):
            entry_first.setdefault(row["mh"], row["scan_mono_ns"])
    scan_to_probe = []
    for row in probe_rows:
        scan_ns = entry_first.get(row.get("mh") or "")
        if scan_ns and row.get("mono_ns"):
            scan_to_probe.append((row["mono_ns"] - scan_ns) / 1e6)
    probe_end = next((r for r in reversed(rows) if r.get("type") == "ipni_event" and r.get("event") == "probe_end"), {})
    scanner_end = next((r for r in reversed(rows) if r.get("type") == "ipni_event" and r.get("event") == "scanner_end"), {})
    union_cid_chain_miss_public = sum(
        1 for r in out_rows
        if isinstance(r.get("union_cid_before_public_ms"), (int, float)) and r["union_cid_before_public_ms"] >= target_ms
        and not (isinstance(r.get("union_before_public_ms"), (int, float)) and r["union_before_public_ms"] >= target_ms)
    )
    union_cid_chain_miss_pumpdev = sum(
        1 for r in out_rows
        if isinstance(r.get("union_cid_before_pumpdev_ms"), (int, float)) and r["union_cid_before_pumpdev_ms"] >= target_ms
        and not (isinstance(r.get("union_before_pumpdev_ms"), (int, float)) and r["union_before_pumpdev_ms"] >= target_ms)
    )
    union_chain_miss_public = sum(
        1 for r in out_rows
        if isinstance(r.get("union_before_public_ms"), (int, float)) and r["union_before_public_ms"] >= target_ms
        and not (isinstance(r.get("chain_before_public_ms"), (int, float)) and r["chain_before_public_ms"] >= target_ms)
    )
    union_chain_miss_pumpdev = sum(
        1 for r in out_rows
        if isinstance(r.get("union_before_pumpdev_ms"), (int, float)) and r["union_before_pumpdev_ms"] >= target_ms
        and not (isinstance(r.get("chain_before_pumpdev_ms"), (int, float)) and r["chain_before_pumpdev_ms"] >= target_ms)
    )
    summary = {
        "input": os.path.abspath(path),
        "warmup_seconds": warmup,
        "target_ms": target_ms,
        "duration_actual_ms": end.get("duration_actual_ms"),
        "denominator_unique_metadata_with_pumpdev": n,
        "unique_metadata_observed": len(items),
        "source_observation_rows": dict(source_events),
        "validated": {
            "chain": sum(1 for r in out_rows if r["chain_validated"]),
            "ipni": sum(1 for r in out_rows if r["ipni_validated"]),
            "union": sum(1 for r in out_rows if r["union_validated"]),
            "ipni_image_candidate": sum(1 for r in out_rows if r["ipni_image_candidate"]),
            "ipni_image_prefix_verified": sum(1 for r in out_rows if r["ipni_image_prefix_verified"]),
            "union_cid": sum(1 for r in out_rows if r["union_cid"]),
        },
        "union_arm_counts": dict(Counter(r.get("union_arm") or "none" for r in out_rows)),
        "union_cid_arm_counts": dict(Counter(r.get("union_cid_arm") or "none" for r in out_rows)),
        "timing": {
            "chain_before_pumpdev_ms": dist(values("chain_before_pumpdev_ms")),
            "ipni_before_pumpdev_ms": dist(values("ipni_before_pumpdev_ms")),
            "union_before_pumpdev_ms": dist(values("union_before_pumpdev_ms")),
            "chain_before_public_ms": dist(values("chain_before_public_ms")),
            "ipni_before_public_ms": dist(values("ipni_before_public_ms")),
            "union_before_public_ms": dist(values("union_before_public_ms")),
            "ipni_image_before_pumpdev_ms": dist(values("ipni_image_before_pumpdev_ms")),
            "ipni_image_before_public_ms": dist(values("ipni_image_before_public_ms")),
            "union_cid_before_pumpdev_ms": dist(values("union_cid_before_pumpdev_ms")),
            "union_cid_before_public_ms": dist(values("union_cid_before_public_ms")),
            "chain_fetch_ms": dist(values("chain_fetch_ms")),
            "ipni_fetch_ms": dist(values("ipni_fetch_ms")),
            "first_chain_observation_before_pumpdev_ms": dist(values("first_chain_observation_before_pumpdev_ms")),
        },
        "target_hits": {
            "chain_before_pumpdev": hit("chain_before_pumpdev_ms"),
            "ipni_before_pumpdev": hit("ipni_before_pumpdev_ms"),
            "union_before_pumpdev": hit("union_before_pumpdev_ms"),
            "chain_before_public": hit("chain_before_public_ms"),
            "ipni_before_public": hit("ipni_before_public_ms"),
            "union_before_public": hit("union_before_public_ms"),
            "ipni_image_before_pumpdev": hit("ipni_image_before_pumpdev_ms"),
            "ipni_image_before_public": hit("ipni_image_before_public_ms"),
            "union_cid_before_pumpdev": hit("union_cid_before_pumpdev_ms"),
            "union_cid_before_public": hit("union_cid_before_public_ms"),
        },
        "union_incremental_target_hits": {
            "over_chain_before_pumpdev": union_chain_miss_pumpdev,
            "over_chain_before_public": union_chain_miss_public,
            "union_cid_over_validated_union_before_pumpdev": union_cid_chain_miss_pumpdev,
            "union_cid_over_validated_union_before_public": union_cid_chain_miss_public,
        },
        "ipni_probe": {
            "rows": len(probe_rows),
            "validated": sum(1 for r in probe_rows if r.get("validated")),
            "status": dict(Counter(str(r.get("status") or 0) for r in probe_rows)),
            "errors": dict(Counter(r.get("error") or "none" for r in probe_rows)),
            "image_candidates": sum(1 for r in probe_rows if r.get("image_cid")),
            "image_candidate_kinds": dict(Counter(r.get("image_block_kind") or "none" for r in probe_rows if r.get("image_cid"))),
            "fallback_rows": sum(1 for r in probe_rows if r.get("fallback_status")),
            "fallback_validated": sum(1 for r in probe_rows if r.get("fallback_status") and r.get("validated")),
            "scan_to_probe_ms": dist(scan_to_probe),
            "end": probe_end,
        },
        "scanner_end": scanner_end,
    }
    return summary, out_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input")
    parser.add_argument("--out", required=True)
    parser.add_argument("--rows-out", default="")
    parser.add_argument("--warmup", type=float, default=10)
    parser.add_argument("--target-ms", type=float, default=500)
    args = parser.parse_args()
    summary, rows = analyze(args.input, args.warmup, args.target_ms)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as out:
        json.dump(summary, out, indent=2, sort_keys=True)
        out.write("\n")
    if args.rows_out:
        with open(args.rows_out, "w", encoding="utf-8") as out:
            for row in rows:
                out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    print(json.dumps({"target_hits": summary["target_hits"],
                      "incremental": summary["union_incremental_target_hits"]}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
