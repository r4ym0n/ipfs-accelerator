"""Correlate R253 live race winners with passively observed inbound wants."""
import json
import statistics
import sys
from collections import Counter, defaultdict


def pct(values, q):
    vals = sorted(values)
    if not vals:
        return None
    pos = (len(vals) - 1) * q / 100
    lo = int(pos)
    hi = min(lo + 1, len(vals) - 1)
    frac = pos - lo
    return round(vals[lo] * (1 - frac) + vals[hi] * frac, 2)


def dist(values):
    vals = list(values)
    if not vals:
        return {"n": 0}
    return {"n": len(vals), "p50": pct(vals, 50), "p90": pct(vals, 90), "mean": round(statistics.fmean(vals), 2)}


def load_jsonl(path):
    for line in open(path, encoding="utf-8"):
        try:
            yield json.loads(line)
        except ValueError:
            continue


def main():
    races_path, wants_path, outpath = sys.argv[1:4]
    wants_by_cid = defaultdict(list)
    want_rows = 0
    watcher_start = 0
    for row in load_jsonl(wants_path):
        if row.get("kind") == "start" and row.get("t"):
            watcher_start = row["t"] / 1000
        if row.get("kind") == "want" and not row.get("cancel") and row.get("cid"):
            wants_by_cid[row["cid"]].append(row)
            want_rows += 1

    rows = []
    winner_rows = []
    coverage = Counter()
    lead_by_peer = defaultdict(list)
    peer_ids = [
        "Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4",
        "12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ",
        "12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx",
        "12D3KooWAAb84uEDvfqdspVXMYhtH1TPuZxtrVp9rAJLZ2arUMj1",
        "12D3KooWMWTgKkzWcQH3PkoWLii2Q69nFPQjBWVTHYxhYZ9ZT4qZ",
        "12D3KooWPWaqxqahnjb9vR57EixTZ3NaQTr1Y57qho9p1CZ57WM6",
    ]
    conditional = {p + "|before": {"cases": 0, "wins": 0} for p in peer_ids}
    conditional.update({p + "|none": {"cases": 0, "wins": 0} for p in peer_ids})
    for race in load_jsonl(races_path):
        if race.get("kind") != "race":
            continue
        event_t = race.get("event_t") or 0
        if watcher_start and event_t and event_t < watcher_start:
            continue
        hot = race.get("arms", {}).get("hot") or {}
        base = race.get("arms", {}).get("base") or {}
        item = {"chain": race.get("chain"), "metadata_cid": race.get("metadata_cid")}
        for role in ("metadata", "image"):
            data = hot.get(role) or {}
            c = data.get("cid") or (race.get("metadata_cid") if role == "metadata" else hot.get("image_cid"))
            ws = wants_by_cid.get(c or "", [])
            if ws:
                coverage[role + "_wanted"] += 1
                first = min(ws, key=lambda x: x.get("t", 0))
                first_t = first.get("t", 0) / 1000
                item[role + "_first_want_peer"] = first.get("remote_peer")
                item[role + "_first_want_rel_event_ms"] = (first_t - event_t) * 1000 if event_t else None
                lead_by_peer[first.get("remote_peer") or ""].append(item[role + "_first_want_rel_event_ms"] or 0)
                winner = data.get("root_peer")
                same = [w for w in ws if w.get("remote_peer") == winner]
                if winner and same:
                    coverage[role + "_winner_had_want"] += 1
                    wt = min(w.get("t", 0) for w in same) / 1000
                    start_t = hot.get("start_t") or event_t
                    winner_rows.append({
                        "role": role,
                        "winner": winner,
                        "winner_want_before_start": wt <= start_t,
                        "winner_want_rel_start_ms": (wt - start_t) * 1000,
                        "hot_ready_delta": (hot.get("ready_ms") or 0) - (base.get("ready_ms") or 0),
                    })
            coverage[role + "_n"] += 1
            winner = data.get("root_peer")
            if c and winner:
                start_t = hot.get("start_t") or event_t
                for p in peer_ids:
                    before = any(w.get("remote_peer") == p and w.get("t", 0) / 1000 <= start_t for w in ws)
                    bucket = conditional[p + ("|before" if before else "|none")]
                    bucket["cases"] += 1
                    if winner == p:
                        bucket["wins"] += 1
        rows.append(item)

    out = {
        "want_rows": want_rows,
        "races": len(rows),
        "coverage": dict(coverage),
        "winner_want_rows": len(winner_rows),
        "winner_want_before_start": sum(1 for x in winner_rows if x["winner_want_before_start"]),
        "winner_want_rel_start_ms": dist([x["winner_want_rel_start_ms"] for x in winner_rows]),
        "conditional_winner_given_want_before_start": {
            (p[-6:] + suffix): conditional[p + suffix]
            for p in peer_ids
            for suffix in ("|before", "|none")
        },
        "first_want_rel_event_ms_by_peer": {p[-6:]: dist(vals) for p, vals in sorted(lead_by_peer.items())},
        "metadata_first_want_rel_event_ms": dist([x["metadata_first_want_rel_event_ms"] for x in rows if x.get("metadata_first_want_rel_event_ms") is not None]),
        "image_first_want_rel_event_ms": dist([x["image_first_want_rel_event_ms"] for x in rows if x.get("image_first_want_rel_event_ms") is not None]),
    }
    with open(outpath, "w", encoding="utf-8") as f:
        f.write(json.dumps(out, sort_keys=True, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
