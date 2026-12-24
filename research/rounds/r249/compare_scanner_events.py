"""Compare event-level scan-before sets between sync-status and public-/head scanners."""
import csv
import json
import sys


def rows(path):
    return list(csv.DictReader(open(path, encoding="utf-8")))


def compare(status_csv, head_csv, head_jsonl, outpath):
    status_rows = rows(status_csv)
    head_rows = rows(head_csv)
    head_start = 0
    head_end = 0
    for line in open(head_jsonl, encoding="utf-8"):
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("kind") == "head_start" and not head_start:
            head_start = row["t"]
        elif row.get("kind") == "head_end":
            head_end = row["t"]
    result = {"head_start": head_start, "head_end": head_end, "windows": {}}
    for extra in (0, 30, 60, 120):
        cutoff = head_start + extra

        def active(row):
            event_t = float(row["event_t"])
            return event_t >= cutoff and (not head_end or event_t <= head_end)

        status = {r["metadata_mh"]: r for r in status_rows if active(r)}
        head = {r["metadata_mh"]: r for r in head_rows if active(r)}
        window = {"unique_metadata": len(status)}
        for field, label in (("metadata_state", "metadata"), ("image_state", "image")):
            status_hit = {k for k, r in status.items() if r[field] == "scan_before"}
            head_hit = {k for k, r in head.items() if r[field] == "scan_before"}
            window[label] = {
                "status_scan_before": len(status_hit),
                "head_scan_before": len(head_hit),
                "intersection": len(status_hit & head_hit),
                "status_only": len(status_hit - head_hit),
                "head_only": len(head_hit - status_hit),
            }
        result["windows"]["head_plus_" + str(extra)] = window
    with open(outpath, "w", encoding="utf-8") as out:
        json.dump(result, out, indent=2, sort_keys=True)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    compare(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4])
