"""Offline oracle for CID-scoped dynamic hot-peer activation.

Uses the static hot-arm outcome as an oracle and asks how often an inbound
want for the exact CID could have selected the same winning peer before a
bounded post-event deadline.  This is an upper-bound feasibility analysis,
not a live implementation measurement.
"""
import json
import sys
from collections import Counter, defaultdict


PEERS = {
    "WPt": "12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx",
    "WAA": "12D3KooWAAb84uEDvfqdspVXMYhtH1TPuZxtrVp9rAJLZ2arUMj1",
    "WMW": "12D3KooWMWTgKkzWcQH3PkoWLii2Q69nFPQjBWVTHYxhYZ9ZT4qZ",
    "WPW": "12D3KooWPWaqxqahnjb9vR57EixTZ3NaQTr1Y57qho9p1CZ57WM6",
}


def rows(path):
    for line in open(path, encoding="utf-8"):
        try:
            yield json.loads(line)
        except ValueError:
            continue


def main():
    races_path, wants_path, outpath = sys.argv[1:4]
    wants = defaultdict(list)
    watcher_start = 0
    for row in rows(wants_path):
        if row.get("kind") == "start":
            watcher_start = row.get("t", 0) / 1000
        if row.get("kind") == "want" and not row.get("cancel"):
            wants[row.get("cid")].append(row)

    races = []
    for row in rows(races_path):
        if row.get("kind") == "race" and row.get("event_t", 0) >= watcher_start:
            races.append(row)

    out = {"races_after_watcher_start": len(races), "policies": {}}
    for label, selected in {
        "sources_only": {"WPt", "WMW", "WPW"},
        "all_hot": set(PEERS),
    }.items():
        for deadline_ms in (100, 300, 1000):
            role_rows = {}
            activations = []
            for role in ("metadata", "image"):
                total = extra_wins = captured = 0
                winner_counts = Counter()
                capture_counts = Counter()
                for race in races:
                    hot = race.get("arms", {}).get("hot") or {}
                    data = hot.get(role) or {}
                    c = data.get("cid") or (race.get("metadata_cid") if role == "metadata" else hot.get("image_cid"))
                    winner = data.get("root_peer")
                    if not c or not winner:
                        continue
                    total += 1
                    event_t = race.get("event_t") or 0
                    completion_t = None
                    if role == "metadata" and hot.get("start_t") and data.get("fetch_ms") is not None:
                        completion_t = hot["start_t"] + data.get("fetch_ms", 0) / 1000
                    signaled = set()
                    for name, pid in PEERS.items():
                        if name not in selected:
                            continue
                        for w in wants.get(c, []):
                            wt = w.get("t", 0) / 1000
                            if w.get("remote_peer") != pid or (wt - event_t) * 1000 > deadline_ms:
                                continue
                            if role == "metadata" and completion_t and wt > completion_t:
                                continue
                            signaled.add(name)
                    if role == "metadata":
                        activations.append(len(signaled))
                    winner_label = next((name for name, pid in PEERS.items() if pid == winner), "baseline")
                    if winner_label in selected:
                        extra_wins += 1
                        winner_counts[winner_label] += 1
                        if winner_label in signaled:
                            captured += 1
                            capture_counts[winner_label] += 1
                role_rows[role] = {
                    "n": total,
                    "extra_peer_wins": extra_wins,
                    "captured_by_exact_want": captured,
                    "capture_rate": round(captured / extra_wins, 4) if extra_wins else None,
                    "extra_winner_counts": dict(winner_counts),
                    "captured_counts": dict(capture_counts),
                }
            key = label + "_" + str(deadline_ms) + "ms"
            out["policies"][key] = dict(role_rows)
            out["policies"][key]["metadata_activations_per_cid"] = {
                "mean": round(sum(activations) / len(activations), 3) if activations else 0,
                "zero": sum(1 for x in activations if x == 0),
                "n": len(activations),
                "static_extra_peers": len(selected),
            }
    with open(outpath, "w", encoding="utf-8") as f:
        f.write(json.dumps(out, sort_keys=True, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
