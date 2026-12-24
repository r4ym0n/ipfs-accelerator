"""Resolve exact metadata after a passive no-fetch control window.

The deliberately delayed fetch cannot influence Bitswap wants recorded during the
window, but lets the analyzer classify image-CID demand offline.
"""
import json
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/research/rounds/r249")
sys.path.insert(0, ROOT + "/services/fetchd/src")

import observe_active_perception as ap  # noqa: E402


def main():
    if len(sys.argv) != 3:
        raise SystemExit("usage: resolve_control_metadata.py events-only.jsonl combined.jsonl")
    src, dst = sys.argv[1:]
    rows = [json.loads(line) for line in open(src, encoding="utf-8") if line.strip()]
    out = open(dst, "w", encoding="utf-8")
    for row in rows:
        out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    out.flush()
    ap.OUT = out
    original_emit = ap.emit

    def tagged_emit(row):
        if row.get("kind") == "metadata":
            row["post_window"] = True
        original_emit(row)

    ap.emit = tagged_emit
    fetcher = ap.MetadataFetcher(workers=8)
    seen = set()
    for row in rows:
        if row.get("kind") != "event" or not row.get("metadata_cid"):
            continue
        cid = row["metadata_cid"]
        if cid in seen:
            continue
        seen.add(cid)
        fetcher.submit(row.get("chain") or "", row.get("token") or "", cid)
    fetcher.pool.shutdown(wait=True)
    out.close()
    print("events", sum(1 for r in rows if r.get("kind") == "event"), "unique_metadata", len(seen))


if __name__ == "__main__":
    main()
