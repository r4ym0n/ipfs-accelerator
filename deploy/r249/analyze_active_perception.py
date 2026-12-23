"""Analyze R249 active-perception timeline JSONL."""
import csv
import json
import os
import math
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone


def parse_iso(value):
    if not value:
        return 0.0
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 0.0


def percentile(values, q):
    vals = sorted(v for v in values if v is not None and math.isfinite(v))
    if not vals:
        return None
    idx = max(0, min(len(vals) - 1, math.ceil(q * len(vals)) - 1))
    return vals[idx]


def dist(values, scale=1.0):
    vals = sorted(v * scale for v in values if v is not None and math.isfinite(v))
    if not vals:
        return {"n": 0}
    return {
        "n": len(vals),
        "min": round(vals[0], 2),
        "p50": round(percentile(vals, 0.5), 2),
        "p90": round(percentile(vals, 0.9), 2),
        "max": round(vals[-1], 2),
        "mean": round(sum(vals) / len(vals), 2),
    }


def confirmed_after_pending_start(confirmed_by_tx, pending_start):
    if not pending_start:
        return set()
    out = set()
    for tx, evs in confirmed_by_tx.items():
        chain_ws = [e["t"] for e in evs if e.get("source") in ("bsc-wss-publicnode", "bsc-wss-drpc")]
        if chain_ws and min(chain_ws) >= pending_start:
            out.add(tx)
    return out


def relation(event_t, entry):
    if not entry:
        return {"state": "not_observed"}
    scan_delta = entry["scan_t"] - event_t
    pub_delta = (entry["pub_ts"] - event_t) if entry.get("pub_ts") else None
    if scan_delta < 0:
        state = "scan_before"
    elif pub_delta is not None and pub_delta < 0:
        state = "published_before_scan_after"
    else:
        state = "scan_after"
    return {
        "state": state,
        "scan_delta_ms": round(scan_delta * 1000, 2),
        "published_delta_ms": round(pub_delta * 1000, 2) if pub_delta is not None else None,
        "scan_lag_ms": round((entry["scan_t"] - entry["pub_ts"]) * 1000, 2) if entry.get("pub_ts") else None,
        "ad": entry.get("ad"),
        "entries": entry.get("entries"),
        "position": entry.get("position"),
        "page_n": entry.get("page_n"),
    }


def main(path, out_json, out_csv):
    rows = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]
    start = next((r["t"] for r in rows if r.get("kind") == "start"), min((r.get("t", 0) for r in rows), default=0))
    end = next((r["t"] for r in rows if r.get("kind") == "end"), max((r.get("t", 0) for r in rows), default=0))

    events = [r for r in rows if r.get("kind") == "event"]
    metadata_rows = [r for r in rows if r.get("kind") == "metadata"]
    scan_ads = [r for r in rows if r.get("kind") == "scan_ad"]
    scan_pages = [r for r in rows if r.get("kind") == "scan_page"]
    pending_rows = [r for r in rows if r.get("kind") == "pending_candidate"]
    pending_progress = [r for r in rows if r.get("kind") == "pending_progress"]

    observations = defaultdict(list)
    for page in scan_pages:
        for pos, mh in enumerate(page.get("mh") or []):
            observations[mh].append({
                "scan_t": page["t"],
                "pub_ts": page.get("last_modified_ts") or 0,
                "ad": page.get("ad"),
                "entries": page.get("entries"),
                "page": page.get("page"),
                "position": pos,
                "page_n": page.get("n"),
                "depth": page.get("depth", 0),
            })
    first_entry = {}
    all_entry = {}
    for mh, obs in observations.items():
        by_scan = sorted(obs, key=lambda x: x["scan_t"])
        first = by_scan[0].copy()
        first["pub_ts"] = min((x["pub_ts"] for x in obs if x.get("pub_ts")), default=first.get("pub_ts") or 0)
        first_entry[mh] = first
        all_entry[mh] = by_scan

    source_summary = {}
    first_by_token = defaultdict(dict)
    token_rows = defaultdict(list)
    for event in events:
        chain = event.get("chain")
        source = event.get("source")
        token = (event.get("token") or "").lower()
        if not chain or not source or not token:
            continue
        token_key = chain + ":" + token
        token_rows[token_key].append(event)
        first_by_token[token_key][source] = min(event["t"], first_by_token[token_key].get(source, float("inf")))
        bucket = source_summary.setdefault(chain + "/" + source, {
            "rows": 0, "unique_notifications": set(), "unique_tokens": set(), "unique_metadata": set(),
            "ipfs_root_rows": 0, "http_or_other_rows": 0, "chain_lags": [],
        })
        bucket["rows"] += 1
        bucket["unique_notifications"].add((event.get("tx") or "", token, event.get("metadata_mh") or ""))
        bucket["unique_tokens"].add(token)
        if event.get("metadata_mh"):
            bucket["unique_metadata"].add(event["metadata_mh"])
            bucket["ipfs_root_rows"] += 1
        else:
            bucket["http_or_other_rows"] += 1
        if event.get("chain_event_ts") and event["t"] >= event["chain_event_ts"] - 5:
            bucket["chain_lags"].append((event["t"] - event["chain_event_ts"]) * 1000)
    for bucket in source_summary.values():
        for key in ("unique_notifications", "unique_tokens", "unique_metadata"):
            bucket[key] = len(bucket[key])
        bucket["chain_timestamp_to_local_ms"] = dist(bucket.pop("chain_lags"))

    def pair_stats(chain, a, b, cutoff=0):
        deltas = []
        a_first = b_first = ties = shared = 0
        coverage_a = coverage_b = 0
        for key, sources in first_by_token.items():
            if not key.startswith(chain + ":"):
                continue
            first_times = {}
            for source, rows in ((a, a), (b, b)):
                vals = [r["t"] for r in token_rows[key] if r.get("source") == rows and r["t"] >= cutoff]
                if vals:
                    first_times[rows] = min(vals)
            if a in first_times:
                coverage_a += 1
            if b in first_times:
                coverage_b += 1
            if a in first_times and b in first_times:
                shared += 1
                delta_ms = (first_times[a] - first_times[b]) * 1000
                deltas.append(delta_ms)
                if delta_ms < -1:
                    a_first += 1
                elif delta_ms > 1:
                    b_first += 1
                else:
                    ties += 1
        return {
            "shared_tokens": shared,
            "a_seen_tokens": coverage_a,
            "b_seen_tokens": coverage_b,
            "a_before": a_first,
            "b_before": b_first,
            "ties_1ms": ties,
            "a_minus_b_ms": dist(deltas),
        }

    cutoff = start + 120 if end - start > 180 else start
    pairs = {
        "solana": {
            "pumpdev_minus_chain": pair_stats("solana", "pumpdev", "solana-logs-mainnet", cutoff),
            "pumpdev_minus_pumpportal": pair_stats("solana", "pumpdev", "pumpportal", cutoff),
            "pumpportal_minus_chain": pair_stats("solana", "pumpportal", "solana-logs-mainnet", cutoff),
        },
        "bsc": {
            "publicnode_minus_drpc": pair_stats("bsc", "bsc-wss-publicnode", "bsc-wss-drpc", cutoff),
            "publicnode_minus_shrine": pair_stats("bsc", "bsc-wss-publicnode", "shrine-bnb", cutoff),
            "drpc_minus_shrine": pair_stats("bsc", "bsc-wss-drpc", "shrine-bnb", cutoff),
        },
    }

    source_coverage_hot = {}
    for chain in ("solana", "bsc"):
        by_token = defaultdict(list)
        for event in events:
            if event.get("chain") == chain and event.get("token") and event["t"] >= cutoff:
                by_token[event["token"].lower()].append(event)
        ipfs_tokens = {tok: rows for tok, rows in by_token.items()
                       if any(r.get("metadata_cid") for r in rows)}
        chain_sources = sorted({r.get("source") for rows in by_token.values() for r in rows if r.get("source")})
        source_coverage_hot[chain] = {
            "union_tokens": len(by_token),
            "union_ipfs_tokens": len(ipfs_tokens),
            "sources": {
                source: {
                    "tokens": sum(1 for rows in by_token.values() if any(r.get("source") == source for r in rows)),
                    "ipfs_tokens": sum(1 for rows in ipfs_tokens.values()
                                       if any(r.get("source") == source and r.get("metadata_cid") for r in rows)),
                }
                for source in chain_sources
            },
        }

    pending_connected = [r["t"] for r in rows if r.get("kind") == "feed_connected" and r.get("source") == "bsc-pending-publicnode"]
    pending_start = min(pending_connected) if pending_connected else 0
    confirmed_by_tx = defaultdict(list)
    for event in events:
        if event.get("chain") == "bsc" and event.get("tx"):
            confirmed_by_tx[event["tx"].lower()].append(event)
    pending_by_tx = {}
    for row in pending_rows:
        tx = (row.get("tx") or "").lower()
        if tx and (tx not in pending_by_tx or row["t"] < pending_by_tx[tx]["t"]):
            pending_by_tx[tx] = row
    exact_leads = []
    exact_block_leads = []
    exact_confirmed = 0
    seen_but_not_exact = 0
    pending_unconfirmed = 0
    pending_method_counts = Counter()
    confirmed_after_start = confirmed_after_pending_start(confirmed_by_tx, pending_start)
    for tx, prow in pending_by_tx.items():
        pending_method_counts[prow.get("method") or "unknown"] += 1
        evs = confirmed_by_tx.get(tx, [])
        chain_ws = [e["t"] for e in evs if e.get("source") in ("bsc-wss-publicnode", "bsc-wss-drpc")]
        if not evs or not chain_ws:
            if prow["t"] < end - 10:
                pending_unconfirmed += 1
            continue
        exact = any((e.get("metadata_cid") or "") in (prow.get("metadata_cids") or []) for e in evs)
        if exact:
            exact_confirmed += 1
            exact_leads.append((min(chain_ws) - prow["t"]) * 1000)
            block_ts = [e.get("chain_event_ts") for e in evs if e.get("chain_event_ts")]
            if block_ts:
                exact_block_leads.append((min(block_ts) - prow["t"]) * 1000)
        else:
            seen_but_not_exact += 1
    calldata_capable = set()
    calldata_rows = []
    if len(sys.argv) > 4 and os.path.exists(sys.argv[4]):
        for line in open(sys.argv[4], encoding="utf-8"):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if row.get("kind") == "bsc_calldata":
                calldata_rows.append(row)
                if row.get("exact_metadata_in_calldata"):
                    calldata_capable.add((row.get("tx") or "").lower())
    capable_after_start = confirmed_after_start & calldata_capable
    exact_txs = {tx for tx, prow in pending_by_tx.items()
                 if any((e.get("metadata_cid") or "") in (prow.get("metadata_cids") or [])
                        for e in confirmed_by_tx.get(tx, []))}
    pending_summary = {
        "connected": bool(pending_start),
        "candidate_tx": len(pending_by_tx),
        "confirmed_tx_after_subscribe": len(confirmed_after_start),
        "exact_confirmed": exact_confirmed,
        "seen_but_metadata_not_exact": seen_but_not_exact,
        "unconfirmed_after_10s": pending_unconfirmed,
        "exact_lead_before_confirmed_log_ms": dist(exact_leads),
        "exact_lead_before_event_block_ts_ms": dist(exact_block_leads),
        "candidate_method_counts": dict(pending_method_counts),
        "latest_progress": pending_progress[-1] if pending_progress else None,
        "calldata_tx": len(calldata_rows),
        "plaintext_capable_confirmed_tx": len(calldata_capable),
        "plaintext_capable_after_subscribe": len(capable_after_start),
        "exact_of_plaintext_capable": len(exact_txs & capable_after_start),
        "direct_to_portal_tx": sum(1 for r in calldata_rows if r.get("direct_to_portal")),
    }

    first_meta = {}
    duplicate_meta_events = 0
    for event in sorted((e for e in events if e.get("metadata_mh")), key=lambda x: x["t"]):
        key = event["chain"] + ":" + event["metadata_mh"]
        if key in first_meta:
            duplicate_meta_events += 1
            continue
        first_meta[key] = event

    meta_by_mh = {}
    meta_status = Counter()
    for row in metadata_rows:
        meta_status[row.get("status", "unknown")] += 1
        mh = row.get("metadata_mh")
        if mh and row.get("status") == "ok" and mh not in meta_by_mh:
            meta_by_mh[mh] = row

    relation_rows = []
    category_counts = Counter()
    image_category_counts = Counter()
    visibility = Counter()
    positions = []
    page_sizes = []
    cooccurrence = Counter()
    pos_diffs = []
    image_minus_meta_scan = []
    image_minus_meta_pub = []

    for key, event in first_meta.items():
        mh = event["metadata_mh"]
        meta = meta_by_mh.get(mh)
        rel = relation(event["t"], first_entry.get(mh))
        category_counts[rel["state"]] += 1
        if rel["state"] == "published_before_scan_after":
            visibility["published_before_event_but_scanned_after"] += 1
        if rel.get("position") is not None:
            positions.append(rel["position"])
            page_sizes.append(rel.get("page_n") or 0)
        image_rel = {"state": "no_metadata_image"}
        image_mh = ""
        image_cid = ""
        if meta and meta.get("image_mh"):
            image_mh = meta["image_mh"]
            image_cid = meta.get("image_cid") or ""
            image_rel = relation(event["t"], first_entry.get(image_mh))
            image_category_counts[image_rel["state"]] += 1
            meta_obs = all_entry.get(mh, [])
            image_obs = all_entry.get(image_mh, [])
            if meta_obs and image_obs:
                same_ads = {x["ad"] for x in meta_obs} & {x["ad"] for x in image_obs}
                same_pages = {x["entries"] for x in meta_obs} & {x["entries"] for x in image_obs}
                if same_ads:
                    cooccurrence["any_same_ad"] += 1
                if same_pages:
                    cooccurrence["any_same_page"] += 1
                    for mo in meta_obs:
                        for io in image_obs:
                            if mo["entries"] == io["entries"] and mo["page"] == io["page"]:
                                pos_diffs.append(abs(mo["position"] - io["position"]))
                meta_first = first_entry.get(mh)
                image_first = first_entry.get(image_mh)
                if meta_first and image_first:
                    image_minus_meta_scan.append((image_first["scan_t"] - meta_first["scan_t"]) * 1000)
                    if meta_first.get("pub_ts") and image_first.get("pub_ts"):
                        image_minus_meta_pub.append((image_first["pub_ts"] - meta_first["pub_ts"]) * 1000)
            cooccurrence["pairs_both_observed"] += 1 if meta_obs and image_obs else 0
        relation_rows.append({
            "chain": event["chain"],
            "first_source": event["source"],
            "token": event["token"],
            "event_t": event["t"],
            "metadata_cid": event.get("metadata_cid") or "",
            "metadata_mh": mh,
            "metadata_state": rel["state"],
            "metadata_scan_delta_ms": rel.get("scan_delta_ms"),
            "metadata_published_delta_ms": rel.get("published_delta_ms"),
            "metadata_scan_lag_ms": rel.get("scan_lag_ms"),
            "metadata_position": rel.get("position"),
            "metadata_page_n": rel.get("page_n"),
            "image_cid": image_cid,
            "image_mh": image_mh,
            "image_state": image_rel.get("state"),
            "image_scan_delta_ms": image_rel.get("scan_delta_ms"),
            "image_published_delta_ms": image_rel.get("published_delta_ms"),
        })

    hot_relations = [r for r in relation_rows if r["event_t"] >= cutoff]
    hot_meta_states = Counter(r["metadata_state"] for r in hot_relations)
    hot_image_states = Counter(r["image_state"] for r in hot_relations)
    scan_before_leads = [-r["metadata_scan_delta_ms"] for r in hot_relations
                         if r["metadata_state"] == "scan_before" and r.get("metadata_scan_delta_ms") is not None]
    image_scan_before_leads = [-r["image_scan_delta_ms"] for r in hot_relations
                               if r["image_state"] == "scan_before" and r.get("image_scan_delta_ms") is not None]
    first_use_hot = {
        "unique_metadata": len(hot_relations),
        "metadata_entry_state": dict(hot_meta_states),
        "metadata_scan_before_ratio": round(hot_meta_states.get("scan_before", 0) / max(1, len(hot_relations)), 4),
        "metadata_scan_before_lead_ms": dist(scan_before_leads),
        "image_entry_state": dict(hot_image_states),
        "image_scan_before_ratio": round(hot_image_states.get("scan_before", 0) / max(1, len(hot_relations)), 4),
        "image_scan_before_lead_ms": dist(image_scan_before_leads),
        "published_before_event_but_scanned_after": hot_meta_states.get("published_before_scan_after", 0),
        "metadata_instant_scan_ceiling_ratio": round((hot_meta_states.get("scan_before", 0) + hot_meta_states.get("published_before_scan_after", 0)) / max(1, len(hot_relations)), 4),
        "image_instant_scan_ceiling_ratio": round((hot_image_states.get("scan_before", 0) + hot_image_states.get("published_before_scan_after", 0)) / max(1, len(hot_relations)), 4),
    }

    ad_by_key = {a.get("ad"): a for a in scan_ads if a.get("ad")}
    ad_to_page0 = defaultdict(list)
    seen_page0 = set()
    for page in scan_pages:
        ad_key = page.get("ad")
        if page.get("page") != 0 or ad_key in seen_page0 or ad_key not in ad_by_key:
            continue
        seen_page0.add(ad_key)
        ad_to_page0[page.get("depth", 0)].append((page["t"] - ad_by_key[ad_key]["t"]) * 1000)
    scan_page_lags = [(p["t"] - p.get("last_modified_ts", 0)) * 1000 for p in scan_pages if p.get("last_modified_ts")]
    scan_page_lags_depth0 = [(p["t"] - p.get("last_modified_ts", 0)) * 1000 for p in scan_pages
                             if p.get("last_modified_ts") and not p.get("depth")]
    scan_page_lags_backfill = [(p["t"] - p.get("last_modified_ts", 0)) * 1000 for p in scan_pages
                               if p.get("last_modified_ts") and p.get("depth")]
    depth0_ads = [a for a in scan_ads if not a.get("depth")]
    publish_to_status = []
    status_to_object = []
    publish_to_object = []
    for ad in depth0_ads:
        lm = ad.get("last_modified_ts") or 0
        status_end = parse_iso(ad.get("status_end"))
        if lm and status_end:
            publish_to_status.append((status_end - lm) * 1000)
            status_to_object.append((ad["t"] - status_end) * 1000)
            publish_to_object.append((ad["t"] - lm) * 1000)

    parent = {}
    nodes = set()
    for ad in scan_ads:
        nodes.add(ad["ad"])
        if ad.get("prev"):
            parent[ad["ad"]] = ad["prev"]
            nodes.add(ad["prev"])
    dsu = {x: x for x in nodes}

    def find(x):
        while dsu[x] != x:
            dsu[x] = dsu[dsu[x]]
            x = dsu[x]
        return x

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            dsu[rb] = ra

    for child, prev in parent.items():
        union(child, prev)
    component_sizes = Counter(find(ad["ad"]) for ad in scan_ads)

    summary = {
        "input": path,
        "window": {"start": start, "end": end, "seconds": round(end - start, 3), "hot_cutoff": cutoff},
        "kind_counts": dict(Counter(r.get("kind") for r in rows)),
        "feed_errors": [r for r in rows if r.get("kind") == "feed_error"],
        "source_summary": source_summary,
        "pairs_hot_after_120s": pairs,
        "source_coverage_hot": source_coverage_hot,
        "entries": {
            "scan_ads": len(scan_ads),
            "scan_pages": len(scan_pages),
            "entry_rows": sum(p.get("n", 0) for p in scan_pages),
            "unique_multihashes": len(observations),
            "duplicate_entry_rows": sum(p.get("n", 0) for p in scan_pages) - len(observations),
            "ad_to_page0_ms": dist([v for vals in ad_to_page0.values() for v in vals]),
            "ad_to_page0_depth0_ms": dist(ad_to_page0.get(0, [])),
            "page_scan_lag_ms": dist(scan_page_lags),
            "page_scan_lag_depth0_ms": dist(scan_page_lags_depth0),
            "page_scan_lag_backfill_ms": dist(scan_page_lags_backfill),
            "publish_to_status_end_ms": dist(publish_to_status),
            "status_end_to_object_scan_ms": dist(status_to_object),
            "publish_to_object_scan_ms": dist(publish_to_object),
            "chain_components_observed": len(component_sizes),
            "largest_component_ads": max(component_sizes.values(), default=0),
            "component_size_distribution": dict(Counter(component_sizes.values())),
        },
        "metadata_fetch": dict(meta_status),
        "bsc_pending": pending_summary,
        "first_use_hot": first_use_hot,
        "first_use": {
            "unique_metadata": len(first_meta),
            "duplicate_metadata_events_after_first": duplicate_meta_events,
            "metadata_entry_state": dict(category_counts),
            "image_entry_state": dict(image_category_counts),
            "published_before_event_but_scanned_after": visibility["published_before_event_but_scanned_after"],
            "metadata_position": dist(positions),
            "metadata_page_n": dist(page_sizes),
            "cooccurrence": dict(cooccurrence),
            "same_page_position_distance": dist(pos_diffs),
            "image_scan_minus_metadata_scan_ms": dist(image_minus_meta_scan),
            "image_published_minus_metadata_published_ms": dist(image_minus_meta_pub),
        },
    }

    with open(out_csv, "w", newline="", encoding="utf-8") as fh:
        fields = list(relation_rows[0].keys()) if relation_rows else []
        writer = csv.DictWriter(fh, fieldnames=fields)
        if fields:
            writer.writeheader()
            writer.writerows(relation_rows)
    with open(out_json, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, ensure_ascii=False, indent=2, sort_keys=True)
    print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
