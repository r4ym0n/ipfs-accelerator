"""Aggregate field JSONL logs. Durations are for the feed path, not user latency."""
import collections
import json
import math
import sys


def profile(lines):
    samples = collections.defaultdict(list)
    counts = collections.Counter()
    for line in lines:
        try:
            r = json.loads(line)
        except ValueError:
            counts['other'] += 1
            continue
        kind = r['event']
        counts[kind] += 1
        if kind == 'ingress':
            samples['parse_us'].append(r['parse_us'])
            if 'early_ms' in r:
                samples['early_ms'].append(r['early_ms'])
        if kind == 'preheat' and r['attempt'] == 1:
            counts['first_ok' if r['ok'] else 'first_error'] += 1
            for field in ('dispatch_ms','queue_ms','worker_ms','worker_cpu_ms','meta_ms','image_stage_ms','pin_ms','ready_ms'):
                if r.get(field) is not None:
                    samples[field].append(r[field])
        if kind == 'heartbeat' and r.get('cpu_cores') is not None:
            samples['cpu_cores'].append(r['cpu_cores'])
    result = {}
    for name,vals in samples.items():
        vals.sort()
        result[name] = [len(vals),vals[math.ceil(.5*len(vals))-1],vals[math.ceil(.95*len(vals))-1]]
    return dict(counts=counts, n_p50_p95=result)


if __name__=='__main__':
    print(json.dumps(profile(sys.stdin)))
