"""Build a replay substituting public-/head scan rows for sync-status scan rows."""
import json
import sys

SCAN_KINDS = {"scan_ad", "scan_page", "scan_end"}


def main(main_path, head_path, outpath):
    with open(outpath, "w", encoding="utf-8") as out:
        for line in open(main_path, encoding="utf-8"):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if row.get("kind") not in SCAN_KINDS:
                out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
        for line in open(head_path, encoding="utf-8"):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if row.get("kind") in ("scan_ad", "scan_page"):
                out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
