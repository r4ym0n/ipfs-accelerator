#!/usr/bin/env python3
"""North-star budget decomposition for intake measurement windows.

For every valid IPFS-image mint event (chain metadata URI is an IPFS CID),
decomposes the T0+5s error budget from the intake side:
  a) image CID validated strictly before T0 (pre-chain prewarm success path)
  b) image CID validated within (T0, T0+5s]
  c) not validated within T0+5s (intake-visible error budget)
plus lead-time percentiles for group (a) and the CID-form split (v0/dag-pb
vs v1-raw) of the uncovered cases. Non-IPFS image URIs are counted but
excluded from the denominator per the north-star definition.

T0 is the public-logs chain event time (ordinary Solana logsSubscribe
baseline). Validation times come from fleet-validated pump_meta/pump_image
rows in the observer capture.
"""
import json
import sys

sys.path.insert(0, "/home/ubuntu/repos/ipfs-accelerator/services/fetchd/src")
from fetchd_core import decode_cid  # noqa: E402


def mh_hex(c):
    try:
        p = decode_cid(c)
    except Exception:
        return None
    if not p:
        return None
    _c, mc, d = p
    return (b'\x12\x20' + d).hex() if mc == 0x12 and len(d) == 32 else None


def strip_ipfs(uri):
    if not uri:
        return None
    u = uri
    if u.startswith('ipfs://'):
        u = u[7:]
    elif '/ipfs/' in u:
        u = u.split('/ipfs/')[-1]
    u = u.strip('/').split('?')[0].split('#')[0]
    if '/' in u:
        return None  # pathed forms out of scope (per R289 analyzer convention)
    return u or None


def pct(vals, q):
    vals = sorted(vals)
    if not vals:
        return None
    return vals[min(len(vals) - 1, max(0, int(round((q / 100.0) * (len(vals) - 1)))))]


def analyze(path):
    rows = [json.loads(l) for l in open(path)]
    # T0 per mint: the earliest public-log chain observation
    t0 = {}
    meta_cid = {}
    for r in rows:
        if r.get('type') == 'image_cid' and r.get('mint') and r.get('arm') in (None, 'chain', 'pumpdev', 'public') or \
           (r.get('type') == 'image_cid' and r.get('mint')):
            m = r['mint']
            if m not in meta_cid:
                meta_cid[m] = r.get('cid')
    # T0 per mint: ordinary Solana logsSubscribe public baseline observation
    # (source == solana-logs-public); pumpdev/launchpad rows are a faster
    # proprietary feed and must not define the north-star baseline
    for r in rows:
        if r.get('type') == 'observation' and r.get('mint') and r.get('source') == 'solana-logs-public':
            m = r['mint']
            t = r.get('time_ms')
            if t is not None and (m not in t0 or t < t0[m]):
                t0[m] = t
    # validated image rows: mh -> earliest validation time (window relative)
    val_meta = {}
    val_img = {}
    for r in rows:
        if r.get('type') == 'pump_meta' and r.get('cid'):
            h = mh_hex(strip_ipfs(r['cid']) or r['cid'])
            if h and (h not in val_meta or r['time_ms'] < val_meta[h]):
                val_meta[h] = r['time_ms']
        elif r.get('type') == 'pump_image' and r.get('cid'):
            h = mh_hex(strip_ipfs(r['cid']) or r['cid'])
            if h and (h not in val_img or r['time_ms'] < val_img[h]):
                val_img[h] = r['time_ms']
    return rows, t0, meta_cid, val_meta, val_img


def main():
    path = sys.argv[1]
    rows, t0, meta_cid, val_meta, val_img = analyze(path)
    # image_cid rows carry the extracted image URI per mint
    img_uri = {}
    for r in rows:
        if r.get('type') == 'image_cid' and r.get('mint'):
            m = r['mint']
            if m not in img_uri and r.get('image'):
                img_uri[m] = r['image']
    # fallback: the fleet's pump_meta validation rows carry the image
    # reference the sniffer itself extracted and hash-verified — observer
    # fetch arms can fail to resolve the same metadata while the fleet
    # succeeded, and those prewarms must not count as misses.
    fleet_img_by_metamh = {}
    for r in rows:
        if r.get('type') == 'pump_meta' and r.get('image') and r.get('cid'):
            h = mh_hex(strip_ipfs(r['cid']) or r['cid'])
            if h and h not in fleet_img_by_metamh:
                fleet_img_by_metamh[h] = r['image']
    for m, cid in meta_cid.items():
        if m not in img_uri and cid:
            h = mh_hex(strip_ipfs(cid) or cid)
            if h and h in fleet_img_by_metamh:
                img_uri[m] = fleet_img_by_metamh[h]
    non_ipfs = 0
    denom = 0
    pre_t0 = within5 = error = 0
    leads = []
    uncovered_forms = {'v0_dagpb': 0, 'v1_raw': 0, 'other': 0}
    no_t0 = 0
    for m, cid in meta_cid.items():
        uri = img_uri.get(m)
        icid = strip_ipfs(uri) if uri else None
        if uri and not icid:
            non_ipfs += 1
            continue
        if not uri:
            # no image uri extracted: still an ipfs metadata event, count in denom
            pass
        if m not in t0:
            no_t0 += 1
            continue
        denom += 1
        ih = mh_hex(icid) if icid else None
        vt = val_img.get(ih) if ih else None
        T = t0[m]
        if vt is not None and vt < T:
            pre_t0 += 1
            leads.append(T - vt)
        elif vt is not None and vt <= T + 5000:
            within5 += 1
        else:
            error += 1
            mc = meta_cid.get(m) or ''
            if mc.startswith('Qm'):
                uncovered_forms['v0_dagpb'] += 1
            elif mc.startswith('bafk'):
                uncovered_forms['v1_raw'] += 1
            else:
                uncovered_forms['other'] += 1
    print(f"mints with metadata: {len(meta_cid)}, non-IPFS image (excluded): {non_ipfs}, no-t0: {no_t0}")
    print(f"denominator (valid IPFS events): {denom}")
    if denom:
        print(f"image validated before T0: {pre_t0} ({100*pre_t0/denom:.1f}%)")
        print(f"validated within (T0,T0+5s]: {within5} ({100*within5/denom:.1f}%)")
        print(f"intake-visible error budget (not within T0+5s): {error} ({100*error/denom:.1f}%)")
        print(f"north-star upper bound from intake side: {100*(pre_t0+within5)/denom:.1f}%")
        print(f"uncovered by metadata CID form: {uncovered_forms}")
        if leads:
            print(f"pre-T0 lead ms: p50 {pct(leads,50):.0f} p90 {pct(leads,90):.0f}")


if __name__ == '__main__':
    main()
