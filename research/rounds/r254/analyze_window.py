#!/usr/bin/env python3
"""Analyze the R254 calldata-vs-logs timing window."""
import argparse
import json
import statistics
from pathlib import Path


def pct(values, q):
    if not values:
        return None
    values = sorted(values)
    pos = (len(values) - 1) * q / 100
    low = int(pos)
    high = min(len(values) - 1, low + 1)
    if low == high:
        return round(values[low], 3)
    return round(values[low] * (high - pos) + values[high] * (pos - low), 3)


def dist(values):
    return dict(n=len(values), p50=pct(values, 50), p90=pct(values, 90),
                min=round(min(values), 3) if values else None,
                max=round(max(values), 3) if values else None,
                mean=round(statistics.mean(values), 3) if values else None)


def load(path):
    rows = []
    with open(path) as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
    return rows


def scan_ts(row):
    return row.get("calldata_ts", row["ts"])


def earliest(rows, key=None):
    if not rows:
        return None
    key = key or (lambda x: x["ts"])
    return min(rows, key=key)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("events", type=Path)
    ap.add_argument("--pending", type=Path)
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()
    rows = load(args.events)
    logs_by_tx = {}
    scans_by_tx = {}
    heads = []
    blocks = []
    probes_meta = []
    probes_image = []
    endpoint_errors = []
    subscription_errors = []
    block_errors = []
    stats = {}
    pending_unique = 0
    for row in rows:
        typ = row.get("type")
        if typ == "log" and row.get("tx_hash"):
            logs_by_tx.setdefault(row["tx_hash"].lower(), []).append(row)
        elif typ == "tx_scan" and row.get("tx_hash"):
            scans_by_tx.setdefault(row["tx_hash"].lower(), []).append(row)
        elif typ == "head":
            heads.append(row)
        elif typ == "block_rx":
            blocks.append(row)
        elif typ == "block_error":
            block_errors.append(row)
        elif typ == "probe_meta":
            probes_meta.append(row)
        elif typ == "probe_image":
            probes_image.append(row)
        elif typ == "endpoint_error":
            endpoint_errors.append(row)
        elif typ == "subscription_error":
            subscription_errors.append(row)
        elif typ == "window_end":
            stats = row.get("stats") or {}
            pending_unique = row.get("pending_unique") or 0

    logs = {txh: earliest(items) for txh, items in logs_by_tx.items()}
    scans = {txh: earliest(items, scan_ts) for txh, items in scans_by_tx.items()}
    heads_by_key = {}
    for head in heads:
        key = (head.get("source"), head.get("number"))
        if key not in heads_by_key or head["ts"] < heads_by_key[key]["ts"]:
            heads_by_key[key] = head

    matched = []
    same_endpoint = []
    for txh, log in sorted(logs.items(), key=lambda x: x[1]["ts"]):
        scan = scans.get(txh)
        row = dict(tx_hash=txh, log_ts=log["ts"], log_source=log.get("source"),
                   log_meta_cid=log.get("meta_cid") or "", token=log.get("token"),
                   scan_found=bool(scan))
        if scan:
            st = scan_ts(scan)
            row.update(scan_ts=st, scan_source=scan.get("source"),
                       visibility_lead_ms=round((log["ts"] - st) * 1000, 3),
                       direct_portal=scan.get("direct_portal"), selector=scan.get("selector"),
                       input_bytes=scan.get("input_bytes"), scan_meta_cid=scan.get("meta_cid", ""),
                       meta_match=bool(scan.get("meta_cid") and scan.get("meta_cid") == log.get("meta_cid")))
            if row["meta_match"]:
                row["actionable_lead_ms"] = row["visibility_lead_ms"]
        matched.append(row)
        for one_scan in scans_by_tx.get(txh, []):
            for one_log in logs_by_tx.get(txh, []):
                if one_scan.get("source") != one_log.get("source"):
                    continue
                pair = dict(tx_hash=txh, source=one_scan.get("source"),
                            direct_portal=one_scan.get("direct_portal"),
                            scan_meta_cid=one_scan.get("meta_cid", ""),
                            log_meta_cid=one_log.get("meta_cid", ""),
                            visibility_lead_ms=round((one_log["ts"] - scan_ts(one_scan)) * 1000, 3))
                head = heads_by_key.get((one_scan.get("source"), one_scan.get("number")))
                if head:
                    pair["head_lead_ms"] = round((one_log["ts"] - head["ts"]) * 1000, 3)
                    pair["block_fetch_ms"] = one_scan.get("since_head_ms")
                pair["meta_match"] = bool(pair["scan_meta_cid"] and pair["scan_meta_cid"] == pair["log_meta_cid"])
                if pair["meta_match"]:
                    pair["actionable_lead_ms"] = pair["visibility_lead_ms"]
                same_endpoint.append(pair)

    visibility_leads = [x["visibility_lead_ms"] for x in matched if "visibility_lead_ms" in x]
    actionable_leads = [x["actionable_lead_ms"] for x in matched if "actionable_lead_ms" in x]
    same_visibility = [x["visibility_lead_ms"] for x in same_endpoint]
    same_actionable = [x["actionable_lead_ms"] for x in same_endpoint if "actionable_lead_ms" in x]
    same_head_leads = [x["head_lead_ms"] for x in same_endpoint if "head_lead_ms" in x]
    same_actionable_head_leads = [x["head_lead_ms"] for x in same_endpoint
                                  if "actionable_lead_ms" in x and "head_lead_ms" in x]
    pair_block_fetch = [x["block_fetch_ms"] for x in same_endpoint if x.get("block_fetch_ms") is not None]
    all_block_fetch = [x["since_head_ms"] for x in blocks if x.get("since_head_ms") is not None]
    ipfs_matched = [x for x in matched if x.get("log_meta_cid")]
    non_ipfs = [x for x in matched if not x.get("log_meta_cid")]
    direct = [x for x in ipfs_matched if x.get("direct_portal") is True]
    wrapper = [x for x in ipfs_matched if x.get("direct_portal") is False]
    missing_scan = [x for x in matched if not x.get("scan_found")]
    extractor_counts = {}
    extractor_correct = {}
    selector_counts = {}
    selector_correct = {}
    for x in ipfs_matched:
        scan = scans.get(x["tx_hash"]) or {}
        extractor = scan.get("extractor") or "none"
        extractor_counts[extractor] = extractor_counts.get(extractor, 0) + 1
        selector = x.get("selector") or "unknown"
        selector_counts[selector] = selector_counts.get(selector, 0) + 1
        if x.get("meta_match"):
            extractor_correct[extractor] = extractor_correct.get(extractor, 0) + 1
            selector_correct[selector] = selector_correct.get(selector, 0) + 1

    def rate(items, pred):
        return dict(n=len(items), ok=sum(1 for x in items if pred(x)))

    meta_by_cid = {}
    for row in probes_meta:
        meta_by_cid.setdefault(row.get("meta_cid"), []).append(row)
    availability = {}
    for cid, items in meta_by_cid.items():
        items = sorted(items, key=lambda x: (x.get("attempt", 0), x["ts"]))
        first = next((x for x in items if x.get("attempt") == 0), items[0] if items else None)
        success = next((x for x in items if x.get("status") == 200), None)
        availability[cid] = dict(
            immediate=bool(first and first.get("status") == 200),
            first_status=first.get("status") if first else None,
            any_success=bool(success),
            success_since_calldata_ms=success.get("since_calldata_ms") if success else None,
            attempts=len(items))
    image_success = [x for x in probes_image if x.get("status") == 200]

    pending = {}
    pending_path = args.pending or args.events.with_name("pending_seen.json")
    if pending_path.exists():
        pending = json.loads(pending_path.read_text())
    pending_leads = []
    for x in ipfs_matched:
        hit = pending.get(x["tx_hash"].lower())
        if hit:
            pending_leads.append(round((x["log_ts"] - hit["ts"]) * 1000, 3))

    per_source = {}
    per_source_actionable = {}
    for x in same_endpoint:
        per_source.setdefault(x["source"], []).append(x["visibility_lead_ms"])
        if "actionable_lead_ms" in x:
            per_source_actionable.setdefault(x["source"], []).append(x["actionable_lead_ms"])

    first_ts = min((r["ts"] for r in rows if "ts" in r), default=0)
    last_ts = max((r["ts"] for r in rows if "ts" in r), default=0)
    summary = dict(
        window_seconds=round(last_ts - first_ts, 3),
        heads=len(heads), blocks=len(blocks), block_errors=block_errors,
        block_bytes=sum(x.get("bytes", 0) for x in blocks),
        block_txs=sum(x.get("tx_count", 0) for x in blocks),
        ws_stats=stats, pending_unique=pending_unique,
        subscription_errors=subscription_errors, endpoint_errors=endpoint_errors[:10],
        flap_logs=len(logs), matched_with_scan=sum(1 for x in matched if x.get("scan_found")),
        visibility_lead_ms=dist(visibility_leads),
        actionable_lead_ms=dist(actionable_leads),
        same_endpoint_visibility_lead_ms=dist(same_visibility),
        same_endpoint_actionable_lead_ms=dist(same_actionable),
        same_endpoint_head_lead_ms=dist(same_head_leads),
        same_endpoint_actionable_head_lead_ms=dist(same_actionable_head_leads),
        matched_block_fetch_ms=dist(pair_block_fetch),
        all_block_fetch_ms=dist(all_block_fetch),
        visibility_lead_by_source={k: dist(v) for k, v in per_source.items()},
        actionable_lead_by_source={k: dist(v) for k, v in per_source_actionable.items()},
        correct_meta=rate(ipfs_matched, lambda x: x.get("meta_match")),
        extracted_any=rate(ipfs_matched, lambda x: bool(x.get("scan_meta_cid"))),
        ipfs_logs=len(ipfs_matched), non_ipfs_logs=len(non_ipfs),
        extractor_counts=extractor_counts, extractor_correct=extractor_correct,
        selector_counts=selector_counts, selector_correct=selector_correct,
        direct_portal=rate(direct, lambda x: bool(x.get("scan_meta_cid"))),
        wrapper=rate(wrapper, lambda x: bool(x.get("scan_meta_cid"))),
        missing_scan=len(missing_scan),
        probes=dict(meta_cids=len(meta_by_cid),
                    immediate=sum(1 for x in availability.values() if x["immediate"]),
                    any_success=sum(1 for x in availability.values() if x["any_success"]),
                    success_since_calldata_ms=dist([x["success_since_calldata_ms"] for x in availability.values()
                                                    if x.get("success_since_calldata_ms") is not None]),
                    image_attempts=len(probes_image), image_success=len(image_success)),
        pending_lead_ms=dist(pending_leads), pending_matches=len(pending_leads),
        pending_positive=sum(1 for x in pending_leads if x > 0),
        actionable_positive=sum(1 for x in same_endpoint if x.get("actionable_lead_ms", 0) > 0),
        actionable_head_positive=sum(1 for x in same_endpoint
                                     if "actionable_lead_ms" in x and x.get("head_lead_ms", 0) > 0),
        matched=matched,
        same_endpoint=same_endpoint,
        availability=availability,
    )
    text = json.dumps(summary, ensure_ascii=False, indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    print(text)


if __name__ == "__main__":
    main()
