#!/usr/bin/env python3
"""Analyze R298 paired leaf-block trustless HTTP events.

HTTP payload is traffic/error evidence, not proof of verified retrieval. Leaf
credit is limited to exact successful leaf lanes or reactive leaf/range sources
that only publish after a leaf hash verifies.
"""
import argparse
import json
import statistics
from collections import Counter


def pct(rows, p):
    if not rows:
        return None
    rows = sorted(rows)
    return rows[min(len(rows) - 1, int((len(rows) - 1) * p / 100 + 0.5))]


def leaf_candidate_stages(arm):
    out = []
    for stage in ('metadata', 'image'):
        peer = str((arm.get(stage) or {}).get('root_peer') or '')
        if 'leaf' in peer or 'range' in peer:
            out.append(stage)
    return out


def verified_leaf_peer(peer):
    peer = str(peer or '')
    if 'leaf-http' in peer or 'range-http' in peer:
        return True
    return peer.startswith('http:') and (peer.endswith('-leaf') or peer.endswith('-range'))


def verified_leaf_stages(arm):
    out = []
    for stage in ('metadata', 'image'):
        peer = str((arm.get(stage) or {}).get('root_peer') or '')
        if verified_leaf_peer(peer):
            out.append(stage)
    return out


def add_row(row, arm, prefix):
    row[prefix + '_status'] = arm.get('status')
    row[prefix + '_ready'] = arm.get('ready_ms')
    row[prefix + '_image_ms'] = arm.get('image_wall_after_metadata_ms')
    row[prefix + '_image_blocks'] = (arm.get('image') or {}).get('blocks')


def summarize(rows, value):
    vals = [x[value] for x in rows if x.get(value) is not None]
    if not vals:
        return {}
    return {
        'pairs': len(vals),
        value + '_p50': statistics.median(vals),
        value + '_mean': statistics.mean(vals),
        value + '_p90': pct(vals, 90),
    }



def traffic_summary(path):
    lanes = {}
    totals = {'requests': 0, 'payload_bytes': 0}
    if not path:
        return lanes, totals
    for line in open(path, errors='replace'):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('msg') != 'bitswap_writeback':
            continue
        for lane, transfer in (row.get('http_transfers') or {}).items():
            out = lanes.setdefault(lane, {'requests': 0, 'payload_bytes': 0})
            out['requests'] += transfer.get('requests') or 0
            out['payload_bytes'] += transfer.get('payload_bytes') or 0
            totals['requests'] += transfer.get('requests') or 0
            totals['payload_bytes'] += transfer.get('payload_bytes') or 0
    return lanes, totals


def leaf_cid_traffic(path):
    out = {}
    if not path:
        return out
    for line in open(path, errors='replace'):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('msg') != 'bitswap_writeback':
            continue
        total = {'requests': 0, 'payload_bytes': 0}
        for lane, transfer in (row.get('http_transfers') or {}).items():
            if not (str(lane).endswith('-leaf') or str(lane).endswith('-range')):
                continue
            total['requests'] += transfer.get('requests') or 0
            total['payload_bytes'] += transfer.get('payload_bytes') or 0
        if total['requests']:
            out[row.get('cid')] = total
    return out

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('events')
    parser.add_argument('--baseline-engine-log')
    parser.add_argument('--union-engine-log')
    args = parser.parse_args()
    races = []
    for line in open(args.events):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('kind') == 'race':
            races.append(row)

    status = Counter()
    winners = Counter()
    paired = []
    leaf_candidate_rows = []
    verified_leaf_rows = []
    union_leaf_traffic = leaf_cid_traffic(args.union_engine_log)
    for race in races:
        base = race.get('arms', {}).get('baseline', {})
        union = race.get('arms', {}).get('union', {})
        status[('baseline', base.get('status'))] += 1
        status[('union', union.get('status'))] += 1
        for arm_name, arm in (('baseline', base), ('union', union)):
            for stage in ('metadata', 'image'):
                peer = (arm.get(stage) or {}).get('root_peer')
                if peer:
                    winners[(arm_name, stage, str(peer))] += 1
        image_cid = union.get('image_cid') or base.get('image_cid')
        image_leaf = union_leaf_traffic.get(image_cid, {'requests': 0, 'payload_bytes': 0})
        row = {'metadata_cid': race.get('metadata_cid'),
               'leaf_candidate_stages': leaf_candidate_stages(union),
               'verified_leaf_stages': verified_leaf_stages(union),
               'leaf_image_requests': image_leaf['requests'], 'leaf_image_payload_bytes': image_leaf['payload_bytes']}
        add_row(row, base, 'baseline')
        add_row(row, union, 'union')
        if row['leaf_candidate_stages']:
            leaf_candidate_rows.append(row)
        if row['verified_leaf_stages']:
            verified_leaf_rows.append(row)
        if base.get('status') == 'ok' and union.get('status') == 'ok':
            row['delta'] = union.get('ready_ms') - base.get('ready_ms')
            row['image_delta'] = union.get('image_wall_after_metadata_ms') - base.get('image_wall_after_metadata_ms')
            paired.append(row)

    multiblock = [x for x in paired if (x.get('baseline_image_blocks') or 0) >= 5 or (x.get('union_image_blocks') or 0) >= 5]
    leaf_multiblock = [x for x in multiblock if x['verified_leaf_stages']]
    deltas = [x['delta'] for x in paired]
    image_deltas = [x['image_delta'] for x in paired]
    summary = {
        'races': len(races),
        'paired_ok': len(paired),
        'status_counts': {f'{k[0]}:{k[1]}': v for k, v in sorted(status.items())},
        'winner_counts': {f'{k[0]}:{k[1]}:{k[2]}': v for k, v in sorted(winners.items())},
        'leaf_candidate_tasks': sum(len(x['leaf_candidate_stages']) for x in leaf_candidate_rows),
        'leaf_candidate_races': len(leaf_candidate_rows),
        'leaf_contributor_tasks': sum(len(x['verified_leaf_stages']) for x in verified_leaf_rows),
        'leaf_contributor_races': len(verified_leaf_rows),
        'leaf_http_traffic_image_races': sum(x['leaf_image_payload_bytes'] > 4096 for x in paired),
        'strict_leaf_rescues': [x for x in verified_leaf_rows if x['union_status'] == 'ok' and x['baseline_status'] != 'ok'],
        'multiblock_pairs': len(multiblock),
        'leaf_multiblock_pairs': len(leaf_multiblock),
    }
    if paired:
        summary.update({
            'delta_p50': statistics.median(deltas),
            'delta_mean': statistics.mean(deltas),
            'image_delta_p50': statistics.median(image_deltas),
            'image_delta_mean': statistics.mean(image_deltas),
            'union_faster': sum(x < 0 for x in deltas),
            'baseline_faster': sum(x > 0 for x in deltas),
            'baseline_ready_p50': statistics.median(x['baseline_ready'] for x in paired),
            'union_ready_p50': statistics.median(x['union_ready'] for x in paired),
            'baseline_ready_p95': pct([x['baseline_ready'] for x in paired], 95),
            'union_ready_p95': pct([x['union_ready'] for x in paired], 95),
        })
    for name, rows in (('multiblock', multiblock), ('leaf_multiblock', leaf_multiblock)):
        if rows:
            summary[name] = {
                'ready_delta': summarize(rows, 'delta'),
                'image_delta': summarize(rows, 'image_delta'),
                'baseline_image_p50': statistics.median(x['baseline_image_ms'] for x in rows),
                'union_image_p50': statistics.median(x['union_image_ms'] for x in rows),
                'union_image_faster': sum(x['image_delta'] < 0 for x in rows),
                'baseline_image_faster': sum(x['image_delta'] > 0 for x in rows),
                'rows': rows,
            }
    baseline_lanes, baseline_total = traffic_summary(args.baseline_engine_log)
    union_lanes, union_total = traffic_summary(args.union_engine_log)
    if args.baseline_engine_log or args.union_engine_log:
        summary['http_traffic'] = {
            'baseline': {'total': baseline_total, 'lanes': baseline_lanes},
            'union': {'total': union_total, 'lanes': union_lanes},
        }
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
