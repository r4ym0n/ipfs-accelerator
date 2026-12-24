"""Score from the chain event ledger, including missing results and non-IPFS."""
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median


def read(path):
    if path.exists():
        with path.open() as f:
            for line in f:
                if line.endswith('\n'):
                    yield json.loads(line)


def quantile(values, q):
    if not values:
        return None
    v = sorted(values)[math.ceil(q * len(values)) - 1]
    return round(v, 2) if math.isfinite(v) else 'inf'


def distribution(ms):
    ok = [x for x in ms if math.isfinite(x)]
    out = dict(n=len(ms), ok=len(ok), under200=sum(x < 200 for x in ms))
    for n in (500, 1000, 3000, 10000):
        out[str(n)] = sum(x <= n for x in ok)
    for p in (50, 95, 99):
        out[f'p{p}'] = quantile(ms, p/100)
        out[f'success_p{p}'] = quantile(ok, p/100)
    return out


def score(dirs):
    totals = Counter()
    classes = defaultdict(list)
    seen, images = set(), set()
    wins, diffs = [], []
    policies = Counter()
    filters = defaultdict(Counter)
    for d in sorted(dirs):
        policy = 'unknown'
        ads, probes, events, users = {}, {}, [], {}
        for ad in read(d/'ads.jsonl'):
            if ad['kind'] == 'page':
                for h in ad['mh']:
                    ads.setdefault(h, ad['t'])
            if ad['kind'] in ('gap','error','page_error'):
                totals[ad['kind']] += 1
        totals['ad_keys'] += len(ads)
        for r in read(d/'events.jsonl'):
            if r['kind'] == 'node' and r['arm'] == 'base':
                policies[r.get('mode', 'pure')] += 1
                policy = r['policy']
            if r['kind'] == 'chain':
                events.append(r)
            elif r['kind'] == 'user':
                users[r['token'], r['arm']] = r
            elif r['kind'] == 'probe':
                probes[r['mh']] = r
                totals['probe_bytes'] += r.get('read', 0)
                totals['warm_image_bytes'] += r.get('size', 0)
                totals['warm_done'] += int(bool(r.get('done')))
                totals['warm_failed'] += int(bool(r.get('warm_error')))
            elif r['kind'] == 'subscription':
                totals['invalid'] += r.get('invalid', 0)
        totals['probes'] += len(probes)
        filters[policy]['probes'] += len(probes)
        for e in sorted(events, key=lambda e:e['t0']):
            mint, h, t = e['token'], e['mh'], e['t0']
            if mint in seen:
                continue
            seen.add(mint)
            a, b = (users.get((mint, k), {}) for k in ('base','pool'))
            labels = ['all', e['uri_kind']]
            filters[policy]['events'] += 1
            if h and h in ads and ads[h] < t:
                totals['opportunity'] += 1
                filters[policy]['opportunities'] += 1
            if h and h in ads:
                labels.append('early_ad' if ads[h] < t else 'late_ad')
            p = probes.get(h, {})
            if p.get('t', math.inf) < t:
                labels.append('selected')
                filters[policy]['selected'] += 1
                if p.get('warm_start', math.inf) < t:
                    labels.append('ready' if p.get('done', math.inf) < t else
                                  'failed_preload' if p.get('warm_error') else 'inflight')
            def latency(x):
                return x['logo_end'] if x.get('ok') and x['logo_end'] <= 10000 else math.inf
            x, y = latency(a), latency(b)
            if math.isfinite(x) and math.isfinite(y):
                if any(a[k] != b[k] for k in ('metadata_sha', 'logo_sha')):
                    totals['conflicts'] += 1
                    x = y = math.inf
                else:
                    diffs.append(x-y)
                    if ('ready' in labels or 'inflight' in labels) and all(
                            p.get(k) == b[k] for k in ('metadata_sha', 'logo_sha')):
                        wins.append(x-y)
                        local = any(b.get(k+'_source','pool') == 'pool' and
                                    b.get(k+'_flight') in ('local_root','join_demand','join_warm')
                                    for k in ('metadata','logo'))
                        totals['verified_crossings'] += int(local and y < 200 <= x)
                        totals['local_reuse'] += int(local)
                        filters[policy]['reuse'] += int(local)
            if x < 200 or (h and h in ads and ads[h] < t):
                totals['base_fast_or_early_metadata'] += 1
            if x < 200 <= y:
                totals['regressions'] += 1
            if y < 200 <= x:
                totals['gains'] += 1
            img = a.get('image') or b.get('image')
            if img and img not in images:
                labels.append('first_observed_image')
                images.add(img)
            for label in labels:
                classes[label].append((x,y))
    if len(policies) > 1:
        raise ValueError('mixed baselines')
    result = {k: dict(base=distribution([x for x,y in v]), ad=distribution([y for x,y in v]))
              for k,v in classes.items()}
    for k, v in [('pairs', diffs), ('verified_preloads', wins)]:
        totals[k] = len(v)
        totals[k+'_faster'] = sum(x>0 for x in v)
        totals[k+'_saved_ms'] = round(median(v), 2) if v else None
    return dict(filters=dict(filters), modes=dict(policies), counts=dict(totals), groups=result)


def goal(summary):
    c = summary['counts']
    g = summary['groups'].get('all')
    if not g or g['base']['n'] < 100:
        return False
    a, b = g['base'], g['ad']
    return (not c.get('conflicts') and b['under200']*2 >= b['n']
            and b['ok'] >= a['ok'] and b['under200'] > a['under200']
            and c.get('verified_crossings', 0) >= 3
            and c['verified_preloads_saved_ms'] > 0
            and (a['p50'] == 'inf' or b['p50'] < a['p50']))


if __name__ == '__main__':
    import sys
    print(json.dumps(score([Path(p) for p in sys.argv[1:]])))

