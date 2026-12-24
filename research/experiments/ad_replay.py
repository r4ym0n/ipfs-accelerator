"""Offline R133 replay. Run with PYTHONPATH=services/fetchd/src .venv/bin/python."""
import json
import sys
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from statistics import median
from fetchd import decode_cid


def load(path):
    pages, ads, samples = [], {}, []
    for w, kind, r in map(json.loads, Path(path).read_text().splitlines()):
        if kind == 'labels':
            snapshot = r
        elif kind == 'live' and 'mh' in r:
            samples.append(dict(r, window=w))
        elif r.get('kind') == 'page':
            pages.append(dict(r, window=w))
        elif r.get('kind') == 'ad':
            ads[w, r['key']] = r
    assert all(w['finished'] for w in snapshot['windows'])
    labels = {r['mh']: r['lead'] for r in snapshot['matches']}
    index = defaultdict(list)
    for i, p in enumerate(pages):
        for key in p['mh']:
            index[p['window'], key].append(i)
    seen = set()
    rows = []
    for x in sorted(samples, key=lambda r: r['t']):
        key = x['mh']
        if key in seen:
            continue
        seen.add(key)
        candidates = [i for i in index[x['window'], key] if pages[i]['t'] <= x['t']]
        i = min(candidates, key=lambda j: abs(x['t'] - pages[j]['t'] - x['age']))
        p = pages[i]
        assert abs(x['t'] - p['t'] - x['age']) < .002
        assert x['group'] == ('small' if len(p['mh']) < 20 else
                              'front' if p['mh'].index(key) < 10 else 'rest')
        rows.append(dict(x, i=i, n=len(p['mh']), lead=labels.get(key)))
    assert len(rows) == sum(g['tested'] for g in snapshot['groups'].values())
    return rows, pages, ads, index


def filters(rows, pages, ads, index):
    groups = defaultdict(Counter)
    for x in rows:
        for split in ['all', 'first3' if x['window'] <= 'w03' else 'later']:
            for group in [x['group'], 'total', 'n1-9' if x['n'] < 10 else
                          'n10-19' if x['n'] < 20 else 'n20+']:
                groups[split + '/' + group].update(
                    tested=1, done=int(bool(x.get('done'))), matched=int(x['lead'] is not None),
                    early=int((x['lead'] or 0) > 0), probe=x.get('read', 0), logo=x.get('size', 0))
    return dict(groups)


def batches(rows, pages, ads, index):
    by_ad = {(p['window'], p['ad']): i for i, p in enumerate(pages)}
    paired = []
    for i, p in enumerate(pages):
        a = ads[p['window'], p['ad']]
        j = by_ad.get((p['window'], a['prev']))
        if j is not None:
            paired.append((j, i))
    gaps = [b['t'] - a['t'] for a, b in zip(pages, pages[1:]) if a['window'] == b['window']]
    def small(i):
        return len(pages[i]['mh']) < 20
    return dict(ads=len(ads), pages=len(pages), unique_ads=len(by_ad), entries=sum(len(p['mh']) for p in pages),
                protocols=Counter(a['protocol'] for a in ads.values()),
                context=Counter(str(a['ctx_entry']) for a in ads.values()),
                more=sum(bool(p['more']) for p in pages), median_observed_gap=median(gaps),
                pairs=Counter(('S' if small(j) else 'L') + ('S' if small(i) else 'L') for j, i in paired),
                reversed=sum(pages[j]['t'] > pages[i]['t'] for j, i in paired))


def links(rows, pages, ads, index):
    valid = [x for x in rows if x.get('done')]
    def key(x):
        _, code, digest = decode_cid(x['image'])
        assert code == 18 and len(digest) == 32
        return '1220' + digest.hex()
    out = defaultdict(Counter)
    sizes = []
    for x in valid:
        w, i = x['window'], x['i']
        t = pages[i]['t']
        pool = {h for p in pages if p['window'] == w and 0 < t - p['t'] <= 5 for h in p['mh']}
        sizes.append(len(pool))
        prev = ads[w, pages[i]['ad']]['prev']
        for y in valid:
            if y['window'] != w:
                continue
            name = 'actual' if x is y else 'same_window_control'
            k = key(y)
            hits = index[w, k]
            out[name].update(total=1, previous_ad=int(any(pages[j]['ad'] == prev for j in hits)), same_page=int(i in hits), in_window=int(bool(hits)),
                             within_5s=int(any(abs(pages[j]['t'] - t) <= 5 for j in hits)),
                             prior_5s=int(any(0 < t - pages[j]['t'] <= 5 for j in hits)),
                             known_by_probe=int(any(pages[j]['t'] <= x['t'] for j in hits)),
                             adjacent=int(any(abs(i-j) == 1 for j in hits)))
        if (x['lead'] or 0) > 0:
            out['early'].update(total=1, prior_5s=int(key(x) in pool))
    out['pool'] = dict(median=median(sizes) if sizes else None, total=sum(sizes))
    return dict(out)


def run(round_id, path):
    fn = {134: filters, 135: batches, 136: links}[round_id]
    result = fn(*load(path))
    out = Path('runs') / f'r{round_id}'
    out.mkdir(exist_ok=True)
    (out / (Path(path).stem + '.json')).write_text(json.dumps(result, indent=2) + '\n')
    return result


if __name__ == '__main__':
    with ProcessPoolExecutor(3) as pool:
        jobs = [pool.submit(run, i, sys.argv[1]) for i in range(134, 137)]
        for job in jobs:
            print(json.dumps(job.result()))

