#!/usr/bin/env python3
"""Sighted-to-validated conversion decomposition for wantsniff fleet windows.

The cross-window causal metric established in R291: of mints whose metadata
multihash appeared in want sightings, what fraction completed pump_meta
validation in-window — independent of public-log timing, so unaffected by
baseline drift. Also reports conversion lag percentiles and the sighted-
never-validated population for replication-lag probing.

Usage: conversion.py <union-jsonl> [<union-jsonl2> ...] [--json out]
"""
import json
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
sys.path.insert(0, ROOT + "/services/fetchd/src")

from fetchd_core import decode_cid  # noqa: E402


def mh_hex(cidstr):
    try:
        parsed = decode_cid(cidstr)
    except Exception:
        return None
    if not parsed:
        return None
    _codec, mh_code, digest = parsed
    if mh_code == 0x12 and len(digest) == 32:
        return (b'\x12\x20' + digest).hex()
    return None


def pct(vals, q):
    vals = sorted(vals)
    if not vals:
        return None
    i = min(len(vals) - 1, max(0, int(round((q / 100.0) * (len(vals) - 1)))))
    return vals[i]


def analyze(path):
    rows = [json.loads(l) for l in open(path)]
    mint_meta = {}
    for r in rows:
        if r.get('type') == 'image_cid' and r.get('mint'):
            mint_meta.setdefault(r['mint'], r.get('cid'))
    want = {}
    val = {}
    for r in rows:
        if r.get('type') == 'want_sighting' and r.get('mh'):
            mh = r['mh']
            if mh not in want or r['time_ms'] < want[mh]:
                want[mh] = r['time_ms']
        elif r.get('type') == 'pump_meta' and r.get('cid'):
            h = mh_hex(r['cid'])
            if h and (h not in val or r['time_ms'] < val[h]):
                val[h] = r['time_ms']
    sighted = validated = both = 0
    lags = []
    never = []
    for m, mc in mint_meta.items():
        h = mh_hex(mc) if mc else None
        if not h:
            continue
        s = h in want
        v = h in val
        if s:
            sighted += 1
        if v:
            validated += 1
        if s and v:
            both += 1
            lags.append(val[h] - want[h])
        elif s and not v:
            never.append({'mint': m, 'cid': mc, 'mh': h, 'sight_ms': want[h]})
    return {
        'file': path,
        'mints': len(mint_meta),
        'sighted': sighted,
        'validated': validated,
        'both': both,
        'conversion_rate': round(both / sighted, 4) if sighted else None,
        'lag_p50_ms': pct(lags, 50),
        'lag_p90_ms': pct(lags, 90),
        'sighted_never': never,
    }


def main():
    # positional inputs only: skip flags and the --json value, which is an
    # output destination, not an input file
    argv = sys.argv[1:]
    args = []
    skip = False
    json_out = None
    for i, a in enumerate(argv):
        if skip:
            skip = False
            continue
        if a == '--json':
            json_out = argv[i + 1] if i + 1 < len(argv) else None
            skip = True
            continue
        if a.startswith('--'):
            continue
        args.append(a)
    out = []
    for path in args:
        res = analyze(path)
        never = res.pop('sighted_never')
        out.append(res)
        print(f"{path}: mints={res['mints']} sighted={res['sighted']} "
              f"validated={res['validated']} both={res['both']} "
              f"conversion={round(100 * (res['conversion_rate'] or 0), 1)}% "
              f"lag_p50={res['lag_p50_ms'] and round(res['lag_p50_ms'])}ms "
              f"lag_p90={res['lag_p90_ms'] and round(res['lag_p90_ms'])}ms "
              f"never={len(never)}")
        probe_path = path.replace('.jsonl', '') + '-never.jsonl'
        with open(probe_path, 'w') as f:
            for x in never[:40]:
                f.write(json.dumps(x) + '\n')
    if json_out:
        json.dump(out, open(json_out, 'w'))


if __name__ == '__main__':
    main()
