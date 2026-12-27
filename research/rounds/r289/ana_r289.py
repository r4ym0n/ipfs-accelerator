#!/usr/bin/env python3
"""R287 supplementary analysis: persistent classify-DB hit rate, want
coverage/lead vs public logsSubscribe, and DHT publish timing.

Inputs:
  --union     raw observe_union_lead output (ndjson, unix time_ms rows)
  --classify-db  persistent classification sqlite (entries: mh blob, kind, image)
  --dhtpoll   dhtpoll ndjson output (optional)
  --out       analysis json output
"""
import argparse
import json
import sqlite3
import sys
from collections import defaultdict


def pct(vals, q):
    vals = sorted(vals)
    if not vals:
        return None
    i = min(len(vals) - 1, max(0, int(round((q / 100.0) * (len(vals) - 1)))))
    return vals[i]


import os
_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', '..'))
sys.path.insert(0, os.path.join(_REPO, 'services', 'fetchd', 'src'))
sys.path.insert(0, os.path.join(_REPO, 'services', 'field'))


from fetchd_core import decode_cid  # noqa: E402 — hard fail if repo layout moves


def mh_bytes_from_cid(cidstr):
    """text CID -> full multihash bytes (sha2-256 assumed for 32B digests)."""
    try:
        parsed = decode_cid(cidstr)
    except Exception:
        return None
    if not parsed:
        return None
    _codec, mh_code, digest = parsed
    if mh_code == 0x12 and len(digest) == 32:
        return b'\x12\x20' + digest
    return None


def load_classify(dbpath):
    conn = sqlite3.connect(dbpath)
    entries = {}
    for mh, kind, image, updated in conn.execute('select mh, kind, image, updated from entries'):
        entries[bytes(mh)] = {'kind': kind, 'image': image, 'updated': updated}
    return entries


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--union', required=True)
    ap.add_argument('--classify-db', required=True)
    ap.add_argument('--dhtpoll')
    ap.add_argument('--out', required=True)
    args = ap.parse_args()

    union_rows = [json.loads(l) for l in open(args.union)]
    classify = load_classify(args.classify_db)

    # ---- mint <-> metadata/image cid links from image_cid rows ----
    mint_meta = {}   # mint -> metadata cid text
    mint_image = {}

    def image_cid_of(v):
        if not v:
            return None
        if v.startswith('ipfs://'):
            rest = v[len('ipfs://'):]
            if '/' in rest:
                # pathed form addresses an image inside a directory DAG; the
                # CID is the directory root, not the image block
                return None
            return rest or None
        if v.startswith('http'):
            parts = [p for p in v.split('/') if p]
            for i, part in enumerate(parts):
                if part == 'ipfs' and i + 1 < len(parts):
                    return parts[i + 1]
            return None
        return v

    for r in union_rows:
        if r.get('type') == 'image_cid' and r.get('mint'):
            mint_meta.setdefault(r['mint'], r.get('cid'))
            ic = image_cid_of(r.get('image'))
            if ic:
                mint_image.setdefault(r['mint'], ic)
    mints = sorted(mint_meta)

    # ---- public logs first observation per mint ----
    public_ev = {}
    for r in union_rows:
        if r.get('type') == 'observation' and r.get('source') == 'solana-logs-public' and r.get('mint'):
            m = r['mint']
            if m not in public_ev or r['time_ms'] < public_ev[m]:
                public_ev[m] = r['time_ms']

    # ---- classify DB hit rate over window mints ----
    # causal correction: a classification only counts as a hit when its
    # `updated` predates the mint's public event — otherwise it is the
    # same-window scanner observing the same entries, not library knowledge.
    meta_hit = image_hit = total = 0
    meta_hit_causal = image_hit_causal = 0
    total_paired = [0]
    img_total_paired = [0]
    kinds = defaultdict(int)
    for m in mints:
        cidstr = mint_meta.get(m)
        if not cidstr:
            continue
        total += 1
        pt = public_ev.get(m)
        mh = mh_bytes_from_cid(cidstr)
        ent = classify.get(mh) if mh else None
        if ent:
            meta_hit += 1
            kinds[ent['kind']] += 1
            if pt and ent.get('updated') and ent['updated'] * 1000 < pt:
                meta_hit_causal += 1
        if pt:
            total_paired[0] += 1
        img = mint_image.get(m)
        if img:
            imh = mh_bytes_from_cid(img)
            if pt:
                img_total_paired[0] += 1
            ient = classify.get(imh) if imh else None
            if ient:
                image_hit += 1
                if pt and ient.get('updated') and ient['updated'] * 1000 < pt:
                    image_hit_causal += 1

    # ---- want coverage / lead vs public logs ----
    want_first = {}
    for r in union_rows:
        if r.get('type') == 'want_sighting':
            mh = r.get('mh')
            if mh and (mh not in want_first or r['time_ms'] < want_first[mh]):
                want_first[mh] = r['time_ms']

    def mh_hex(cidstr):
        mhb = mh_bytes_from_cid(cidstr)
        return mhb.hex() if mhb else None

    meta_cover = meta_cover500 = paired = 0
    meta_leads = []
    img_cover = img_cover500 = img_paired = 0
    img_leads = []
    for m in mints:
        pt = public_ev.get(m)
        if not pt:
            continue
        paired += 1
        cidstr = mint_meta.get(m)
        hx = mh_hex(cidstr) if cidstr else None
        if hx and hx in want_first:
            lead = pt - want_first[hx]
            if lead > 0:
                meta_cover += 1
                meta_leads.append(lead)
                if lead >= 500:
                    meta_cover500 += 1
        img = mint_image.get(m)
        if img:
            img_paired += 1
            ihx = mh_hex(img)
            if ihx and ihx in want_first:
                lead = pt - want_first[ihx]
                if lead > 0:
                    img_cover += 1
                    img_leads.append(lead)
                    if lead >= 500:
                        img_cover500 += 1

    # ---- sniffer-validated pump rows (pump_meta/pump_image) ----
    val_meta_first = {}
    val_img_rows = []
    for r in union_rows:
        if r.get('type') == 'pump_meta' and r.get('cid'):
            mhb = mh_bytes_from_cid(r['cid'])
            key = mhb.hex() if mhb else r['cid']
            if key not in val_meta_first or r['time_ms'] < val_meta_first[key][0]:
                val_meta_first[key] = (r['time_ms'], r.get('image') or '')
        elif r.get('type') == 'pump_image':
            val_img_rows.append(r)

    vmeta_cover = vmeta500 = vpaired = 0
    vmeta_leads = []
    vimg_cover = 0
    vimg_leads = []
    for m in mints:
        pt = public_ev.get(m)
        if not pt:
            continue
        vpaired += 1
        mc = mint_meta.get(m)
        mhb = mh_bytes_from_cid(mc) if mc else None
        hit = val_meta_first.get(mhb.hex() if mhb else '')
        if hit and pt - hit[0] > 0:
            vmeta_cover += 1
            lead = pt - hit[0]
            vmeta_leads.append(lead)
            if lead >= 500:
                vmeta500 += 1
            img_cid = hit[1]
            real_img = mint_image.get(m)
            im1 = mh_bytes_from_cid(img_cid) if img_cid else None
            im2 = mh_bytes_from_cid(real_img) if real_img else None
            if im1 and im2 and im1 == im2:
                vimg_cover += 1
                vimg_leads.append(lead)

    out = {
        'validated': {
            'pump_meta_rows': len(val_meta_first),
            'meta_before_public': vmeta_cover,
            'meta_paired': vpaired,
            'meta_cover_rate': round(vmeta_cover / vpaired, 4) if vpaired else None,
            'meta_before_public_500ms': vmeta500,
            'meta_lead_p50_ms': pct(vmeta_leads, 50),
            'image_exact_cover': vimg_cover,
            'image_lead_p50_ms': pct(vimg_leads, 50),
        },
        'window': {
            'mints': len(mints),
            'public_paired': paired,
        },
        'classify_db': {
            'metadata_hit': meta_hit,
            'metadata_total': total,
            'metadata_hit_rate': round(meta_hit / total, 4) if total else None,
            'image_hit': image_hit,
            'image_total': len(mint_image),
            'image_hit_rate': round(image_hit / len(mint_image), 4) if mint_image else None,
            'metadata_hit_causal': meta_hit_causal,
            'metadata_hit_rate_causal': round(meta_hit_causal / total_paired[0], 4) if total_paired[0] else None,
            'image_hit_causal': image_hit_causal,
            'image_hit_rate_causal': round(image_hit_causal / img_total_paired[0], 4) if img_total_paired[0] else None,
            'kinds': dict(kinds),
        },
        'want': {
            'sightings_unique': len(want_first),
            'metadata_before_public': meta_cover,
            'metadata_paired': paired,
            'metadata_cover_rate': round(meta_cover / paired, 4) if paired else None,
            'metadata_before_public_500ms': meta_cover500,
            'metadata_lead_p50_ms': pct(meta_leads, 50),
            'metadata_lead_p90_ms': pct(meta_leads, 90),
            'image_before_public': img_cover,
            'image_paired': img_paired,
            'image_cover_rate': round(img_cover / img_paired, 4) if img_paired else None,
            'image_before_public_500ms': img_cover500,
            'image_lead_p50_ms': pct(img_leads, 50),
            'image_lead_p90_ms': pct(img_leads, 90),
        },
    }

    # ---- DHT timing ----
    if args.dhtpoll:
        try:
            polls = [json.loads(l) for l in open(args.dhtpoll)]
        except FileNotFoundError:
            polls = []
        found = [p for p in polls if p.get('found_ms')]
        timeouts = [p for p in polls if p.get('timeout')]
        lags = [p['lag_ms'] for p in found]
        # provider-found vs public chain time: match by multihash hex of
        # window image/metadata cids
        cidset = {}
        for m in mints:
            for c in (mint_meta.get(m), mint_image.get(m)):
                if c:
                    hx = mh_hex(c)
                    if hx:
                        cidset[hx] = m
        rel = []
        pre_chain = 0
        matched = 0
        for p in found:
            hx = None
            # dhtpoll cid may be hex mh or text cid; normalize
            pc = p.get('cid', '')
            if len(pc) == 68 and all(ch in '0123456789abcdefABCDEF' for ch in pc):
                hx = pc.lower()
            else:
                hx = mh_hex(pc)
            m = cidset.get(hx or '')
            if not m:
                continue
            matched += 1
            pt = public_ev.get(m)
            if pt:
                delta = pt - p['found_ms']
                rel.append(delta)
                if delta > 0:
                    pre_chain += 1
        out['dht'] = {
            'tracked': len(polls),
            'found': len(found),
            'timeout': len(timeouts),
            'coverage': round(len(found) / len(polls), 4) if polls else None,
            'sight_to_provider_lag_p50_ms': pct(lags, 50),
            'sight_to_provider_lag_p90_ms': pct(lags, 90),
            'window_cid_matched': matched,
            'provider_before_public_logs': pre_chain,
            'provider_lead_p50_ms': pct(rel, 50),
            'provider_lead_p90_ms': pct(rel, 90),
        }

    json.dump(out, open(args.out, 'w'), indent=2)
    print(json.dumps(out, indent=2))


if __name__ == '__main__':
    main()
