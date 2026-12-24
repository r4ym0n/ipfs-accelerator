"""Score research/rounds/r194/feed.py output. Missing and failed reads count as infinity."""
import json
import math
import statistics as st
import sys
from collections import Counter, defaultdict
from pathlib import Path


def nearest(xs, q):
    if not xs:
        return None
    return sorted(xs)[math.ceil(len(xs) * q) - 1]


def dist(values):
    finite = [x for x in values if math.isfinite(x)]
    return {
        'n': len(values), 'ok': len(finite),
        'under_200': sum(x < 200 for x in values),
        'under_500': sum(x < 500 for x in values),
        'under_1000': sum(x < 1000 for x in values),
        'under_3000': sum(x < 3000 for x in values),
        'under_10000': sum(x < 10000 for x in values),
        'all_p50': round(nearest(values, .5), 3) if values and math.isfinite(nearest(values, .5)) else 'inf',
        'success_p50': round(st.median(finite), 3) if finite else None,
        'success_p95': round(nearest(finite, .95), 3) if finite else None,
    }


def score(rows):
    events = {}
    results = defaultdict(dict)
    subscription = []
    for r in rows:
        if r['kind'] == 'event':
            events[r['token']] = r
        elif r['kind'] == 'result':
            results[r['token']][r['arm']] = r
        else:
            subscription.append(r)
    supported = {k: v for k, v in events.items() if v.get('meta')}
    first_images = {}
    seen_images = set()
    for token, event in supported.items():
        image = ''
        for arm in ('control', 'race'):
            image = image or results.get(token, {}).get(arm, {}).get('image', '')
        if image and image not in seen_images:
            seen_images.add(image)
            first_images[token] = event

    def build(group):
        out = {}
        diffs = []
        conflicts = 0
        for arm in ('control', 'race'):
            vals = []
            errors = Counter()
            dispatch = []
            meta_ms = []
            image_ms = []
            cache = Counter()
            winners = Counter()
            for token in group:
                r = results.get(token, {}).get(arm)
                vals.append(r.get('total_ms', float('inf')) if r and r.get('ok') else float('inf'))
                if r:
                    errors[r.get('error') or 'ok'] += 1
                    dispatch.append(r.get('dispatch_ms', 0))
                    if r.get('meta_ms') is not None:
                        meta_ms.append(r['meta_ms'])
                    if r.get('total_ms') is not None and r.get('meta_ms') is not None:
                        image_ms.append(r['total_ms'] - r['meta_ms'])
                    for stage in ('meta', 'image_result'):
                        x = r.get(stage) or {}
                        if x.get('cache'):
                            cache[stage + '_' + x['cache']] += 1
                        if x.get('winner'):
                            winners[x['winner']] += 1
            out[arm] = dist(vals)
            out[arm].update(errors=dict(errors), dispatch_p95=nearest(dispatch, .95) if dispatch else None,
                            meta_p50=round(st.median(meta_ms), 3) if meta_ms else None,
                            image_stage_p50=round(st.median(image_ms), 3) if image_ms else None,
                            cache=dict(cache), winners=dict(winners))
        for token in group:
            a = results.get(token, {}).get('control', {})
            b = results.get(token, {}).get('race', {})
            if a.get('meta', {}).get('sha256') and b.get('meta', {}).get('sha256') and a['meta']['sha256'] != b['meta']['sha256']:
                conflicts += 1
            if a.get('image_result', {}).get('sha256') and b.get('image_result', {}).get('sha256') and a['image_result']['sha256'] != b['image_result']['sha256']:
                conflicts += 1
            if a.get('ok') and b.get('ok'):
                diffs.append(a['total_ms'] - b['total_ms'])
        out.update(paired=len(diffs), race_faster=sum(x > 0 for x in diffs),
                   paired_saving_p50=round(st.median(diffs), 3) if diffs else None,
                   sha256_conflicts=conflicts)
        return out

    return {
        'events': len(events), 'supported_ipfs_roots': len(supported), 'first_images': len(first_images),
        'uri_kinds': dict(Counter(e.get('uri_kind') for e in events.values())),
        'all_events': build(set(events)),
        'ipfs_roots': build(set(supported)),
        'first_image_events': build(set(first_images)),
        'subscription': subscription,
    }


def directory_sizes(path):
    out = {}
    for child in Path(path).iterdir():
        if child.is_dir() and (child.name.startswith('node-') or child.name.startswith('cache-')):
            total = sum(p.stat().st_size for p in child.rglob('*') if p.is_file())
            out[child.name] = total
    return out


def main(path):
    rows = [json.loads(x) for x in (Path(path) / 'events.jsonl').read_text().splitlines()]
    out = score(rows)
    out['directory_bytes'] = directory_sizes(Path(path))
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main(Path(sys.argv[1]))
