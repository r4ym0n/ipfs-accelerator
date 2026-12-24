"""Summarize one research/rounds/r194/live.py events.jsonl."""
import json
import math
import statistics as st
import sys
from collections import Counter
from pathlib import Path


def nearest(xs, q):
    if not xs:
        return None
    return sorted(xs)[math.ceil(len(xs) * q) - 1]


def arm(rows, name):
    vals = [r[name]['ms'] for r in rows if r[name].get('ok')]
    return {
        'ok': len(vals),
        'under_200': sum(x < 200 for x in vals),
        'under_500': sum(x < 500 for x in vals),
        'under_1000': sum(x < 1000 for x in vals),
        'under_3000': sum(x < 3000 for x in vals),
        'under_10000': sum(x < 10000 for x in vals),
        'p50_ms': round(st.median(vals), 3) if vals else None,
        'p95_ms': round(nearest(vals, .95), 3) if vals else None,
        'errors': Counter(r[name].get('error') or str(r[name].get('status')) for r in rows if not r[name].get('ok')),
    }


def main(path):
    rows = [json.loads(x) for x in (Path(path) / 'events.jsonl').read_text().splitlines()]
    both = [r for r in rows if r['control'].get('ok') and r['race'].get('ok')]
    diff = [r['control']['ms'] - r['race']['ms'] for r in both]
    out = {
        'samples': len(rows),
        'control': arm(rows, 'control'),
        'race': arm(rows, 'race'),
        'paired_success': len(both),
        'race_faster': sum(x > 0 for x in diff),
        'paired_saving_p50_ms': round(st.median(diff), 3) if diff else None,
        'sha256_conflicts': sum(r.get('sha256_match') is False for r in rows),
        'winners': Counter(r['race'].get('winner') for r in rows if r['race'].get('ok')),
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main(Path(sys.argv[1]))
