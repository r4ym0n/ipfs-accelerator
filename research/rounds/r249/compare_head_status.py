"""Compare R249 cid.contact sync-status discovery with direct public /head discovery."""
import json
import sys


def load(path):
    rows = []
    for line in open(path, encoding="utf-8"):
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return rows


def dist(vals):
    vals = sorted(vals)
    if not vals:
        return {"n": 0}
    def pct(p):
        return vals[min(len(vals) - 1, int((len(vals) - 1) * p / 100))]
    return {"n": len(vals), "min": round(vals[0], 2), "p50": round(pct(50), 2),
            "p90": round(pct(90), 2), "max": round(vals[-1], 2),
            "mean": round(sum(vals) / len(vals), 2)}


def scan_index(rows, depth0_only=True):
    ads = {}
    pages = []
    mh_first = {}
    entries_first = {}
    for row in rows:
        if depth0_only and row.get("depth"):
            continue
        if row.get("kind") == "scan_ad":
            ads[row.get("ad")] = row
        elif row.get("kind") == "scan_page":
            pages.append(row)
            entries_first.setdefault(row.get("entries"), row["t"])
            for mh in row.get("mh") or []:
                if mh not in mh_first or row["t"] < mh_first[mh]["t"]:
                    mh_first[mh] = {"t": row["t"], "ad": row.get("ad"), "entries": row.get("entries")}
    return ads, pages, mh_first, entries_first


def compare_subset(s_ads, s_pages, s_mh, h_ads, h_pages, h_mh, hot, end):
    s_hot_ads = {a for a, r in s_ads.items() if hot <= r["t"] <= end}
    h_hot_ads = {a for a, r in h_ads.items() if hot <= r["t"] <= end}
    common_ads = s_hot_ads & h_hot_ads
    ad_diffs = [(h_ads[a]["t"] - s_ads[a]["t"]) * 1000 for a in common_ads]
    s_hot_mh = {m for m, r in s_mh.items() if hot <= r["t"] <= end}
    h_hot_mh = {m for m, r in h_mh.items() if hot <= r["t"] <= end}
    common_mh = s_hot_mh & h_hot_mh
    mh_diffs = [(h_mh[m]["t"] - s_mh[m]["t"]) * 1000 for m in common_mh]
    return {
        "status": {"ads": len(s_hot_ads), "pages": sum(1 for p in s_pages if hot <= p["t"] <= end),
                   "multihashes": len(s_hot_mh), "entry_rows": sum(p.get("n", 0) for p in s_pages if hot <= p["t"] <= end)},
        "public_head": {"ads": len(h_hot_ads), "pages": sum(1 for p in h_pages if hot <= p["t"] <= end),
                        "multihashes": len(h_hot_mh), "entry_rows": sum(p.get("n", 0) for p in h_pages if hot <= p["t"] <= end)},
        "overlap": {"ads": len(common_ads), "multihashes": len(common_mh),
                    "status_ads_also_in_head_ratio": round(len(common_ads) / max(1, len(s_hot_ads)), 4),
                    "head_ads_also_in_status_ratio": round(len(common_ads) / max(1, len(h_hot_ads)), 4),
                    "status_mh_also_in_head_ratio": round(len(common_mh) / max(1, len(s_hot_mh)), 4),
                    "head_mh_also_in_status_ratio": round(len(common_mh) / max(1, len(h_hot_mh)), 4)},
        "head_minus_status_ad_ms": dist(ad_diffs),
        "head_minus_status_multihash_ms": dist(mh_diffs),
    }


def main(status_path, head_path, outpath):
    status_rows = load(status_path)
    head_rows = load(head_path)
    s_ads0, s_pages0, s_mh0, _ = scan_index(status_rows, True)
    h_ads0, h_pages0, h_mh0, _ = scan_index(head_rows, True)
    s_ads, s_pages, s_mh, _ = scan_index(status_rows, False)
    h_ads, h_pages, h_mh, _ = scan_index(head_rows, False)
    head_start = min((r["t"] for r in head_rows if r.get("kind") == "head_start"), default=0)
    status_end = max((r["t"] for r in status_rows if r.get("kind") in ("end", "scan_end")), default=0)
    head_end = max((r["t"] for r in head_rows if r.get("kind") == "head_end"), default=0)
    common_end = min(x for x in (status_end, head_end) if x) if status_end and head_end else 0
    hot = head_start + 30 if head_start else 0
    summary = {
        "hot_after": hot,
        "common_end": common_end,
        "depth0_only": compare_subset(s_ads0, s_pages0, s_mh0, h_ads0, h_pages0, h_mh0, hot, common_end),
        "including_backfill": compare_subset(s_ads, s_pages, s_mh, h_ads, h_pages, h_mh, hot, common_end),
        "public_head_polling": {
            "polls": sum(1 for r in head_rows if r.get("kind") == "head_poll"),
            "unique_heads": len({r.get("head") for r in head_rows if r.get("kind") == "head_poll"}),
        },
    }
    with open(outpath, "w", encoding="utf-8") as out:
        json.dump(summary, out, indent=2, sort_keys=True)
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
