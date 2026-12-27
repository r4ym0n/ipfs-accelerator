#!/usr/bin/env python3
"""Summarize paired reverse-leaf probes.

Only raw-leaf DAGs with more leaf links than the retrieval width (8) can be
affected by leaf ordering. Narrow raw-leaf and legacy DAG-PB-leaf cases are
kept as placebo cohorts.
"""
import collections
import json
import statistics
import sys

WIDE_RAW_LEAF = {
    "bafybeibcgdqo36kmp22dgfjbrdrvwyv74sj2ea534dm6jvzzf7kys23zce",
    "bafybeie32pyby7h7i254w3oc6uf5mfkraekme5ybmbxqnikbshsguhygne",
    "bafybeihxtlq3vi55xtmspsmjwsvlcw4qayws6hyptnypi7khn2t6bgtxxy",
}


def med(values):
    return round(statistics.median(values), 2) if values else None


def mean(values):
    return round(statistics.mean(values), 2) if values else None


def klass(cid):
    if cid in WIDE_RAW_LEAF:
        return "wide_raw_leaf_treatment"
    if cid.startswith("bafy"):
        return "narrow_raw_leaf_placebo"
    return "legacy_dagpb_leaf_placebo"


def verified(row):
    return row.get("status") == 200 and row.get("sha_ok") is True and row.get("size_ok") is True and not row.get("error")


def traffic(row):
    wb = row.get("writeback") or {}
    if not wb:
        return None
    bitswap = sum(x.get("bytes", 0) for x in wb.get("transfers", {}).values())
    kubo = wb.get("http_transfers", {}).get("kubo-network", {}).get("payload_bytes")
    if kubo is None:
        return None
    return {"bitswap_bytes": bitswap, "kubo_network_bytes": kubo, "measured_bytes": bitswap + kubo}


def group(rows):
    out = {
        "pairs": len(rows),
        "base_ms_median": med([x["base_ms"] for x in rows]),
        "reverse_ms_median": med([x["reverse_ms"] for x in rows]),
        "delta_ms_mean": mean([x["delta_ms"] for x in rows]),
        "delta_ms_median": med([x["delta_ms"] for x in rows]),
        "positive": sum(x["delta_ms"] > 0 for x in rows),
        "negative": sum(x["delta_ms"] < 0 for x in rows),
    }
    for arm in ("base", "reverse"):
        traffic_rows = [x[arm + "_traffic"] for x in rows if x.get(arm + "_traffic")]
        for field in ("bitswap_bytes", "kubo_network_bytes", "measured_bytes"):
            values = [x[field] for x in traffic_rows]
            out[arm + "_" + field + "_median"] = med(values)
            out[arm + "_" + field + "_mean"] = mean(values)
        out[arm + "_traffic_rows"] = len(traffic_rows)
    return out


def summarize(rows):
    by = collections.defaultdict(dict)
    for row in rows:
        by[(row["source"], row["cid"], row.get("rep", 0))][row["arm"]] = row
    pairs = []
    invalid_pair_rows = []
    for (source, cid, rep), arms in sorted(by.items()):
        if "base" not in arms or "reverse" not in arms:
            continue
        base, reverse = arms["base"], arms["reverse"]
        if not verified(base) or not verified(reverse):
            invalid_pair_rows.append({
                "source": source,
                "rep": rep,
                "cid": cid,
                "class": klass(cid),
                "base_status": base.get("status"),
                "reverse_status": reverse.get("status"),
                "base_error": base.get("error"),
                "reverse_error": reverse.get("error"),
                "base_sha_ok": base.get("sha_ok"),
                "reverse_sha_ok": reverse.get("sha_ok"),
                "base_size_ok": base.get("size_ok"),
                "reverse_size_ok": reverse.get("size_ok"),
            })
            continue
        pairs.append({
            "source": source,
            "rep": rep,
            "cid": cid,
            "class": klass(cid),
            "base_ms": base["ms"],
            "reverse_ms": reverse["ms"],
            "delta_ms": round(base["ms"] - reverse["ms"], 2),
            "base_traffic": traffic(base),
            "reverse_traffic": traffic(reverse),
        })
    classes = sorted(set(x["class"] for x in pairs))
    return {
        "rows": len(rows),
        "pairs": len(pairs),
        "excluded_invalid_pairs": len(invalid_pair_rows),
        "excluded_invalid_pair_rows": invalid_pair_rows,
        "all": group(pairs),
        "by_class": {name: group([x for x in pairs if x["class"] == name]) for name in classes},
        "pair_rows": pairs,
    }


def main():
    rows = []
    for path in sys.argv[1:]:
        source = path.rstrip("/").split("/")[-2]
        for line in open(path):
            row = json.loads(line)
            row["source"] = source
            rows.append(row)
    print(json.dumps(summarize(rows), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
