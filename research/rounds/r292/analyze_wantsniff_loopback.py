#!/usr/bin/env python3
"""Analyze R292 paired wantsniff-loopback events."""
import argparse
import base64
import json
import statistics
from collections import Counter
from pathlib import Path


def pct(rows, p):
    if not rows:
        return None
    rows = sorted(rows)
    return rows[min(len(rows) - 1, int((len(rows) - 1) * p / 100 + 0.5))]


def load_json(path):
    try:
        return json.loads(Path(path).read_text())
    except Exception:
        return {}


def b58decode(text):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    value = 0
    for ch in text:
        value = value * 58 + alphabet.index(ch)
    raw = value.to_bytes((value.bit_length() + 7) // 8, "big") if value else b""
    return b"\0" * (len(text) - len(text.lstrip("1"))) + raw


def cid_digest_key(cid):
    try:
        cid = str(cid or "")
        if cid.startswith("Qm"):
            raw = b58decode(cid)
        elif cid.startswith("b"):
            text = cid[1:].upper()
            text += "=" * ((8 - len(text) % 8) % 8)
            raw = base64.b32decode(text)
        else:
            return cid
        return raw[-32:].hex() if len(raw) >= 32 else cid
    except Exception:
        return str(cid or "")


def validated_cache_summary(events_path, sniff):
    base = Path(events_path).parent
    files = sorted(base.glob("sniffer-*/validated.ndjson"))
    out = {"files": len(files), "type_counts": {}, "unique_pump_meta": 0, "unique_pump_image": 0,
           "meta_pre_event_races": 0, "meta_during_race_races": 0,
           "image_pre_event_races": 0, "image_during_race_races": 0,
           "any_pre_event_races": 0, "any_during_race_races": 0,
           "meta_ever_races": 0, "image_ever_races": 0, "any_ever_races": 0,
           "want_meta_pre_event_races": 0, "want_image_pre_event_races": 0,
           "want_meta_during_race_races": 0, "want_image_during_race_races": 0,
           "want_any_pre_event_races": 0, "want_any_during_race_races": 0,
           "want_meta_ever_races": 0, "want_image_ever_races": 0, "want_any_ever_races": 0,
           "image_exact_match_note": "lower bound: pump_image rows are often validated leaf blocks, while race image_cid is the UnixFS root"}
    meta_rows = []
    image_rows = []
    want_rows = []
    for path in files:
        try:
            lines = path.read_text(errors="replace").splitlines()
        except OSError:
            continue
        for line in lines:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            typ = str(row.get("type") or "")
            out["type_counts"][typ] = out["type_counts"].get(typ, 0) + 1
            ts = float(row.get("time_ms") or 0) / 1000
            if typ == "want" and row.get("mh"):
                want_rows.append((ts, str(row.get("mh"))[-64:]))
            elif typ == "pump_meta" and row.get("cid"):
                meta_rows.append((ts, cid_digest_key(row.get("cid"))))
            elif typ == "pump_image" and row.get("cid"):
                image_rows.append((ts, cid_digest_key(row.get("cid"))))
    out["unique_pump_meta"] = len({x[1] for x in meta_rows})
    out["unique_pump_image"] = len({x[1] for x in image_rows})
    races = []
    try:
        lines = open(events_path).read().splitlines()
    except OSError:
        return out
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get("kind") == "race":
            races.append(row)
    def hit(rows, key, start, end):
        return any(digest == key and start <= ts <= end for ts, digest in rows)

    def before(rows, key, start):
        return any(digest == key and ts < start for ts, digest in rows)
    for race in races:
        start = float(race.get("event_t") or 0)
        union_end = float(((race.get("arms") or {}).get("union") or {}).get("end_t") or start)
        meta_key = cid_digest_key(race.get("metadata_cid"))
        arms = (race.get("arms") or {})
        image_key = cid_digest_key(
            race.get("image_cid")
            or (arms.get("union") or {}).get("image_cid")
            or (arms.get("baseline") or {}).get("image_cid")
        )
        meta_pre = before(meta_rows, meta_key, start)
        meta_during = hit(meta_rows, meta_key, start, union_end)
        image_pre = before(image_rows, image_key, start)
        image_during = hit(image_rows, image_key, start, union_end)
        meta_ever = any(digest == meta_key for _, digest in meta_rows)
        image_ever = any(digest == image_key for _, digest in image_rows)
        want_meta_pre = before(want_rows, meta_key, start)
        want_image_pre = before(want_rows, image_key, start)
        want_meta_during = hit(want_rows, meta_key, start, union_end)
        want_image_during = hit(want_rows, image_key, start, union_end)
        want_meta_ever = any(digest == meta_key for _, digest in want_rows)
        want_image_ever = any(digest == image_key for _, digest in want_rows)
        out["meta_pre_event_races"] += int(meta_pre)
        out["meta_during_race_races"] += int(meta_during)
        out["image_pre_event_races"] += int(image_pre)
        out["image_during_race_races"] += int(image_during)
        out["any_pre_event_races"] += int(meta_pre or image_pre)
        out["any_during_race_races"] += int(meta_during or image_during)
        out["meta_ever_races"] += int(meta_ever)
        out["image_ever_races"] += int(image_ever)
        out["any_ever_races"] += int(meta_ever or image_ever)
        out["want_meta_pre_event_races"] += int(want_meta_pre)
        out["want_image_pre_event_races"] += int(want_image_pre)
        out["want_any_pre_event_races"] += int(want_meta_pre or want_image_pre)
        out["want_meta_during_race_races"] += int(want_meta_during)
        out["want_image_during_race_races"] += int(want_image_during)
        out["want_any_during_race_races"] += int(want_meta_during or want_image_during)
        out["want_meta_ever_races"] += int(want_meta_ever)
        out["want_image_ever_races"] += int(want_image_ever)
        out["want_any_ever_races"] += int(want_meta_ever or want_image_ever)
    return out


def sniffer_transfer_summary(path, sniffer_ids):
    out = {"writebacks_with_sniffer": 0, "sniffer_blocks": 0, "sniffer_bytes": 0,
           "direct_writebacks": 0, "union_bitswap_writebacks": 0, "possible_loser_writebacks": 0,
           "cids": [], "peer_counts": {}}
    if not path:
        return out
    try:
        lines = open(path).read().splitlines()
    except OSError:
        return out
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('msg') != 'bitswap_writeback':
            continue
        hits = []
        for peer, tr in (row.get('transfers') or {}).items():
            if peer in sniffer_ids and isinstance(tr, dict):
                hits.append((peer, int(tr.get('blocks') or 0), int(tr.get('bytes') or 0)))
        if not hits:
            continue
        out['writebacks_with_sniffer'] += 1
        out['cids'].append(row.get('cid'))
        winner = str(row.get('peer') or '')
        if winner in sniffer_ids:
            out['direct_writebacks'] += 1
        elif 'bitswap' in winner:
            out['union_bitswap_writebacks'] += 1
        else:
            out['possible_loser_writebacks'] += 1
        for peer, blocks, bytes_ in hits:
            out['sniffer_blocks'] += blocks
            out['sniffer_bytes'] += bytes_
            key = f"{peer}:{row.get('peer')}"
            out['peer_counts'][key] = out['peer_counts'].get(key, 0) + 1
    return out


def process_usage_summary(events_path):
    path = Path(events_path).parent / "process-usage.jsonl"
    rows = []
    try:
        for line in path.read_text().splitlines():
            try:
                rows.append(json.loads(line))
            except ValueError:
                pass
    except OSError:
        return {}
    by_pid = {}
    for row in rows:
        if isinstance(row.get("cpu_s"), (int, float)):
            by_pid.setdefault(int(row.get("pid") or 0), []).append(row)
    out = {}
    for pid, group in sorted(by_pid.items()):
        group.sort(key=lambda x: x.get("t") or 0)
        if len(group) < 2:
            continue
        first, last = group[0], group[-1]
        dt = max(.001, last["t"] - first["t"])
        delta = max(0.0, last["cpu_s"] - first["cpu_s"])
        role = str(last.get("comm") or "")
        cwd = str(last.get("cwd") or "")
        if "/baseline" in cwd:
            role += ":baseline"
        elif "/union" in cwd:
            role += ":union"
        elif "sniffer-" in cwd:
            role += ":" + cwd.rsplit("sniffer-", 1)[1].split("/", 1)[0]
        key = f"{role}:{pid}"
        out[key] = {"cpu_s_end_total": round(last["cpu_s"], 3), "cpu_s_observed_delta": round(delta, 3),
                    "cpu_fraction_observed": round(delta / dt, 4), "rss_kib_end": int(last.get("rss_kib") or 0),
                    "samples": len(group), "cwd": cwd}
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('events')
    parser.add_argument('--sniffers', default='')
    parser.add_argument('--sniffers-warmup', default='')
    parser.add_argument('--sniffers-end', default='')
    parser.add_argument('--union-engine-log', default='')
    args = parser.parse_args()
    sniff = load_json(args.sniffers) if args.sniffers else {}
    sniff_warmup = load_json(args.sniffers_warmup) if args.sniffers_warmup else {}
    sniff_end = load_json(args.sniffers_end) if args.sniffers_end else {}
    sniffer_ids = {x.get('peer_id') for x in sniff.get('instances', []) if x.get('peer_id')}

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
    sniffer_rows = []
    for race in races:
        base = race.get('arms', {}).get('baseline', {})
        union = race.get('arms', {}).get('union', {})
        status[('baseline', base.get('status'))] += 1
        status[('union', union.get('status'))] += 1
        sniffer_stages = []
        for arm_name, arm in (('baseline', base), ('union', union)):
            for stage in ('metadata', 'image'):
                peer = str((arm.get(stage) or {}).get('root_peer') or '')
                if peer:
                    winners[(arm_name, stage, peer)] += 1
                if arm_name == 'union' and peer in sniffer_ids:
                    sniffer_stages.append(stage)
        row = {
            'metadata_cid': race.get('metadata_cid'),
            'baseline_status': base.get('status'),
            'union_status': union.get('status'),
            'baseline_ready': base.get('ready_ms'),
            'union_ready': union.get('ready_ms'),
            'sniffer_stages': sniffer_stages,
        }
        if sniffer_stages:
            sniffer_rows.append(row)
        if base.get('status') == 'ok' and union.get('status') == 'ok':
            row['delta'] = union.get('ready_ms') - base.get('ready_ms')
            paired.append(row)

    deltas = [x['delta'] for x in paired]
    summary = {
        'races': len(races),
        'paired_ok': len(paired),
        'sniffer_ids': sorted(sniffer_ids),
        'status_counts': {f'{k[0]}:{k[1]}': v for k, v in sorted(status.items())},
        'winner_counts': {f'{k[0]}:{k[1]}:{k[2]}': v for k, v in sorted(winners.items())},
        'sniffer_winner_tasks': sum(len(x['sniffer_stages']) for x in sniffer_rows),
        'sniffer_races': len(sniffer_rows),
        'strict_sniffer_rescues': [x for x in sniffer_rows if x['union_status'] == 'ok' and x['baseline_status'] != 'ok'],
        'sniffer_large_leads': [x for x in sniffer_rows if x.get('delta') is not None and x['delta'] <= -500],
        'sniffer_large_regressions': [x for x in sniffer_rows if x.get('delta') is not None and x['delta'] >= 500],
        'sniffer_warmup_end': sniff_warmup,
        'sniffer_end': sniff_end,
        'sniffer_transfers': sniffer_transfer_summary(args.union_engine_log, sniffer_ids),
        'sniffer_validated_cache': validated_cache_summary(args.events, sniff),
        'process_usage': process_usage_summary(args.events),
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
