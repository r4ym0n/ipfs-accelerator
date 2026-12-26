"""Analyze R272 pre-chain image-CID discovery lead.

T0 is the first PumpDev create event for each distinct metadata multihash.
The accelerated timestamp is the first IPNI probe validation that parses an image CID.
The baseline timestamp is the independent post-event metadata fetch validation.
"""
import collections
import json
import os
import statistics
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '../../..'))
sys.path.insert(0, os.path.join(ROOT, 'research/rounds/r247'))
import analyze_full


def median(xs):
    return round(statistics.median(xs), 2) if xs else None


def pct(xs, q):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int((len(xs) - 1) * q))], 2)


def load(path):
    rows = []
    with open(path) as src:
        for line in src:
            try:
                rows.append(json.loads(line))
            except ValueError:
                pass
    return rows


def summarize(rows):
    full = analyze_full.summarize(rows)
    start = next((r for r in rows if r.get('kind') == 'start'), {})
    probes = {}
    baseline = {}
    entries = {}
    creates = []
    for row in rows:
        kind = row.get('kind')
        if kind == 'scan_page':
            for mh in row.get('mh') or []:
                entries.setdefault(mh, row['t'])
        elif kind == 'probe_result' and row.get('mh'):
            probes.setdefault(row['mh'], row)
        elif kind == 'baseline_metadata_result' and row.get('mh'):
            baseline.setdefault(row['mh'], row)
        elif kind == 'create':
            creates.append(row)

    first_events = {}
    for row in sorted(creates, key=lambda r: r['t']):
        if row.get('mh') and row['mh'] not in first_events:
            first_events[row['mh']] = row
    events = list(first_events.values())
    warm_t = (start.get('t') or 0) + 120

    def image_probe(row):
        return (row and row.get('content_kind') in ('raw_token_ipfs', 'pb_token_ipfs')
                and row.get('verified') and row.get('image') and row.get('validated_t'))

    def rows_for(events):
        out = []
        for event in events:
            probe = probes.get(event['mh'])
            base = baseline.get(event['mh'])
            row = {'mint': event.get('mint'), 'cid': event.get('cid'), 'signature': event.get('signature'),
                   't': event['t'], 'mh': event['mh'], 'event_t': event['t']}
            scan_t = entries.get(event['mh'])
            if scan_t:
                row['entry_scan_before_event'] = scan_t < event['t']
                row['entry_before_scan'] = row['entry_scan_before_event']
                row['entry_scan_delta_ms'] = round((scan_t - event['t']) * 1000, 2)
                if row['entry_scan_before_event']:
                    row['entry_scan_lead_ms'] = round((event['t'] - scan_t) * 1000, 2)
            if image_probe(probe):
                row['accelerated_image_cid_t'] = probe['validated_t']
                row['accelerated_before_event'] = probe['validated_t'] < event['t']
                row['accelerated_delta_ms'] = round((probe['validated_t'] - event['t']) * 1000, 2)
                if row['accelerated_before_event']:
                    row['accelerated_lead_ms'] = round((event['t'] - probe['validated_t']) * 1000, 2)
            if image_probe(base):
                row['baseline_image_cid_t'] = base['validated_t']
                row['baseline_ws_to_image_cid_ms'] = round((base['validated_t'] - event['t']) * 1000, 2)
            if row.get('accelerated_image_cid_t') and row.get('baseline_image_cid_t'):
                row['paired_net_lead_ms'] = round((row['baseline_image_cid_t'] - row['accelerated_image_cid_t']) * 1000, 2)
                row['paired_net_positive'] = row['paired_net_lead_ms'] > 0
            out.append(row)
        return out

    def metrics(name, selected):
        denom = len(selected)
        accel_hits = [r for r in selected if r.get('accelerated_before_event')]
        leads = [r['accelerated_lead_ms'] for r in accel_hits]
        baseline_ms = [r['baseline_ws_to_image_cid_ms'] for r in selected if isinstance(r.get('baseline_ws_to_image_cid_ms'), (int, float))]
        paired = [r for r in selected if isinstance(r.get('paired_net_lead_ms'), (int, float))]
        paired_ms = [r['paired_net_lead_ms'] for r in paired]
        positive = [x for x in paired_ms if x > 0]
        hit_paired_ms = [r['paired_net_lead_ms'] for r in accel_hits
                         if isinstance(r.get('paired_net_lead_ms'), (int, float))]
        scan_before = [r for r in selected if r.get('entry_scan_before_event')]
        scan_leads = [r['entry_scan_lead_ms'] for r in scan_before]
        scan_converted = [r for r in scan_before if r.get('accelerated_before_event')]
        return {
            name + '_events': denom,
            name + '_entry_scan_before_event': len(scan_before),
            name + '_entry_scan_before_event_pct': round(len(scan_before) / denom * 100, 2) if denom else None,
            name + '_entry_scan_lead_ms_p50': median(scan_leads),
            name + '_scan_before_converted_to_image_cid': len(scan_converted),
            name + '_scan_before_conversion_pct': round(len(scan_converted) / len(scan_before) * 100, 2) if scan_before else None,
            name + '_image_cid_before_event': len(accel_hits),
            name + '_image_cid_before_event_pct': round(len(accel_hits) / denom * 100, 2) if denom else None,
            name + '_accelerated_lead_ms_p50': median(leads),
            name + '_accelerated_lead_ms_p90': pct(leads, .9),
            name + '_accelerated_lead_ms_max': max(leads) if leads else None,
            name + '_baseline_ws_to_image_cid_ms_n': len(baseline_ms),
            name + '_baseline_ws_to_image_cid_ms_p50': median(baseline_ms),
            name + '_baseline_ws_to_image_cid_ms_p90': pct(baseline_ms, .9),
            name + '_paired_n': len(paired),
            name + '_paired_net_positive': len(positive),
            name + '_paired_net_lead_ms_p50': median(paired_ms),
            name + '_paired_net_lead_ms_p90': pct(paired_ms, .9),
            name + '_hit_paired_n': len(hit_paired_ms),
            name + '_hit_net_lead_ms_p50': median(hit_paired_ms),
            name + '_hit_net_lead_ms_p90': pct(hit_paired_ms, .9),
        }

    all_rows = rows_for(events)
    warm_rows = rows_for([event for event in events if event['t'] >= warm_t])
    result = {
        'rows': len(rows),
        'events_unique_metadata': len(events),
        'warm_after_s': 120,
    }
    result.update(metrics('all', all_rows))
    result.update(metrics('warm', warm_rows))
    result.update({
        'probes': len(probes),
        'token_metadata_validated': full.get('token_metadata_validated'),
        'probe_statuses': full.get('probe_statuses'),
        'probe_errors': full.get('probe_errors'),
        'verified_kinds': full.get('verified_kinds'),
        'probe_ms_p50': full.get('probe_ms_p50'),
        'probe_ms_p90': full.get('probe_ms_p90'),
        'scan_to_probe_ms_p50': full.get('scan_to_probe_ms_p50'),
        'scan_to_probe_ms_p90': full.get('scan_to_probe_ms_p90'),
        'max_probe_queue': full.get('max_probe_queue'),
        'first_events_shadow_image_before': full.get('first_events_shadow_image_before'),
        'unique_first_shadow_image_before': full.get('unique_first_shadow_image_before'),
        'probes_per_first_shadow_image': full.get('probes_per_first_shadow_image'),
        'baseline_within_1s': full.get('baseline_within_1s'),
        'baseline_within_3s': full.get('baseline_within_3s'),
        'shadow_within_1s': full.get('shadow_within_1s'),
        'shadow_within_3s': full.get('shadow_within_3s'),
        'correlated': all_rows,
        'full_summary': {k: v for k, v in full.items() if k != 'correlated'},
    })
    status = collections.Counter(str(r.get('status')) for r in baseline.values() if r.get('status'))
    result['baseline_statuses'] = dict(status)
    return result


def main(path, out=None):
    result = summarize(load(path))
    text = json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    if out:
        open(out, 'w').write(text + '\n')
    else:
        print(text)


if __name__ == '__main__':
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None)
