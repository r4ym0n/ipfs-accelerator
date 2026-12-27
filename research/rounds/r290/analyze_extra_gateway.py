#!/usr/bin/env python3
"""Analyze R290 paired extra-trustless-gateway events."""
import argparse
import json
import statistics
from collections import Counter


def pct(rows, p):
    if not rows:
        return None
    rows = sorted(rows)
    return rows[min(len(rows) - 1, int((len(rows) - 1) * p / 100 + 0.5))]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('events')
    parser.add_argument('--extra-peer-id', action='append', default=[],
                        help='direct peer ID that exists only in the union arm; repeatable')
    args = parser.parse_args()
    races = []
    end = None
    for line in open(args.events):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('kind') == 'race':
            races.append(row)
        elif row.get('kind') == 'end':
            end = row

    status = Counter()
    winners = Counter()
    paired = []
    network = []
    for race in races:
        base = race.get('arms', {}).get('baseline', {})
        union = race.get('arms', {}).get('union', {})
        status[('baseline', base.get('status'))] += 1
        status[('union', union.get('status'))] += 1
        union_peers = []
        for arm_name, arm in (('baseline', base), ('union', union)):
            for stage in ('metadata', 'image'):
                peer = (arm.get(stage) or {}).get('root_peer')
                if peer:
                    winners[(arm_name, stage, str(peer))] += 1
                    peer_text = str(peer)
                    if arm_name == 'union' and (peer_text.startswith('http:fallback-2') or peer_text in args.extra_peer_id):
                        union_peers.append(stage)
        row = {
            'metadata_cid': race.get('metadata_cid'),
            'baseline_status': base.get('status'),
            'union_status': union.get('status'),
            'baseline_ready': base.get('ready_ms'),
            'union_ready': union.get('ready_ms'),
            'extra_stages': union_peers,
        }
        if union_peers:
            network.append(row)
        if base.get('status') == 'ok' and union.get('status') == 'ok':
            row['delta'] = union.get('ready_ms') - base.get('ready_ms')
            paired.append(row)

    deltas = [x['delta'] for x in paired]
    summary = {
        'races': len(races),
        'paired_ok': len(paired),
        'status_counts': {f'{k[0]}:{k[1]}': v for k, v in sorted(status.items())},
        'winner_counts': {f'{k[0]}:{k[1]}:{k[2]}': v for k, v in sorted(winners.items())},
        'extra_winner_tasks': sum(len(x['extra_stages']) for x in network),
        'extra_races': len(network),
        'strict_extra_rescues': [x for x in network if x['union_status'] == 'ok' and x['baseline_status'] != 'ok'],
        'extra_large_leads': [x for x in network if x.get('delta') is not None and x['delta'] <= -500],
        'extra_large_regressions': [x for x in network if x.get('delta') is not None and x['delta'] >= 500],
    }
    if paired:
        summary.update({
            'delta_p50': statistics.median(deltas),
            'delta_mean': statistics.mean(deltas),
            'union_faster': sum(x < 0 for x in deltas),
            'baseline_faster': sum(x > 0 for x in deltas),
            'baseline_ready_p50': statistics.median(x['baseline_ready'] for x in paired),
            'union_ready_p50': statistics.median(x['union_ready'] for x in paired),
            'baseline_ready_p90': pct([x['baseline_ready'] for x in paired], 90),
            'union_ready_p90': pct([x['union_ready'] for x in paired], 90),
            'baseline_ready_p95': pct([x['baseline_ready'] for x in paired], 95),
            'union_ready_p95': pct([x['union_ready'] for x in paired], 95),
        })
    if end:
        summary['kubo_bw'] = {arm: ((end.get('final') or {}).get(arm) or {}).get('fake_kubo') for arm in ('baseline', 'union')}
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
