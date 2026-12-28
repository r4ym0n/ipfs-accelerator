#!/usr/bin/env python3
"""Read-only BSC Flap feed race: Shrine vs one or more standard chain WebSockets.

The tool records first local receipt times for the same token in one process,
using monotonic timestamps. It never downloads metadata/images and never talks
to production services. Endpoint URLs are inputs only and are never written to
output files because they may contain API keys.
"""
import argparse
import asyncio
import json
import os
import re
import sys
import time
from collections import defaultdict
from pathlib import Path

import websockets

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
sys.path.insert(0, str(REPO / 'services/fetchd/src'))
# In the production offline package fetchd*.py sits beside this file.
sys.path.insert(0, str(HERE))
import fetchd  # noqa: E402
from telemetry import emit  # noqa: E402

BSC_ADDR_RE = re.compile(r'0x[0-9a-fA-F]{40}')
NAME_RE = re.compile(r'[a-z0-9][a-z0-9_-]{0,31}')
FLAP_PORTAL = fetchd.FLAP_PORTAL
FLAP_TOPIC0 = fetchd.FLAP_TOPIC0
DEFAULT_SHRINE = 'wss://api.shrine.trade/bnb/api/launches/ws?protocols=FLAP'


def env_int(name, default):
    raw = os.getenv(name)
    if raw in (None, ''):
        return default
    try:
        return int(raw)
    except ValueError:
        raise ValueError(name + ' must be an integer')


def env_flag(name, default=True):
    raw = os.getenv(name)
    if raw in (None, ''):
        return default
    if raw == '1':
        return True
    if raw == '0':
        return False
    raise ValueError(name + ' must be 0 or 1')


def now_row():
    return time.time(), time.monotonic_ns()


def parse_endpoint(value, kind):
    name, sep, url = value.partition('=')
    name = name.strip().lower()
    url = url.strip()
    if not sep or not NAME_RE.fullmatch(name) or not url.startswith(('wss://', 'ws://')):
        raise ValueError(kind + ' endpoint must be name=wss://...')
    return name, url


def endpoint_list(values, env_value, kind):
    raw = list(values or [])
    if not raw and env_value:
        raw = [x.strip() for x in env_value.split(',') if x.strip()]
    out = []
    for value in raw:
        ep = parse_endpoint(value, kind)
        if any(ep[0] == old[0] or ep[1] == old[1] for old in out):
            raise ValueError('duplicate ' + kind + ' endpoint')
        out.append(ep)
    return out


def historical_feed_event(value, start_wall):
    try:
        ts = float(value)
    except (TypeError, ValueError):
        return False
    if ts > 1e12:
        ts /= 1000
    return 0 < ts < start_wall


def ws_error_fields(exc):
    fields = {'error': type(exc).__name__}
    if isinstance(exc, websockets.InvalidStatus):
        response = exc.response
        fields['http_status'] = response.status_code
        fields['http_reason'] = response.reason_phrase
        body = response.body[:160].decode('utf-8', 'replace').strip()
        if body:
            fields['error_body'] = body
    return fields


class Recorder:
    def __init__(self, outdir, duration, warmup, tie_ms):
        self.outdir = Path(outdir)
        self.outdir.mkdir(parents=True, exist_ok=True)
        self.raw = open(self.outdir / 'events.jsonl', 'x', buffering=1, encoding='utf-8')
        self.duration = duration
        self.warmup = warmup
        self.tie_ms = tie_ms
        self.start_wall, self.start_mono = now_row()
        self.measure_wall = self.start_wall + warmup
        self.stop_at = self.start_wall + duration
        self.events = defaultdict(dict)  # token -> source -> row
        self.lock = asyncio.Lock()
        self.counts = defaultdict(int)
        self.errors = defaultdict(int)
        self.connects = defaultdict(int)
        self.last_event = {}

    def write(self, row):
        self.raw.write(json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n')

    async def status(self, source, state, **fields):
        row = dict(type='status', source=source, state=state, wall=time.time(), **fields)
        self.write(row)
        emit('feed_ab_status', source=source, state=state, **fields)
        if state == 'connected':
            self.connects[source] += 1
        elif state == 'error':
            self.errors[source] += 1

    async def event(self, source, token, **fields):
        wall, mono = now_row()
        token = token.lower()
        row = dict(type='event', source=source, token=token, wall=wall, mono_ns=mono,
                   warmup=wall < self.measure_wall, **fields)
        async with self.lock:
            self.write(row)
            self.counts[source] += 1
            self.last_event[source] = wall
            if not row['warmup'] and source not in self.events[token]:
                self.events[token][source] = row
            emit('feed_ab_event', **{k: v for k, v in row.items() if k not in ('type', 'mono_ns')})

    def close(self):
        self.raw.close()


async def chain_flap_feed(rec, name, url):
    filt = {'address': FLAP_PORTAL, 'topics': [FLAP_TOPIC0]}
    while time.time() < rec.stop_at:
        try:
            async with websockets.connect(url, open_timeout=10, ping_interval=20,
                                          ping_timeout=20, max_size=2 << 20) as ws:
                async def call(i, method, params):
                    await ws.send(json.dumps(dict(jsonrpc='2.0', id=i, method=method, params=params)))
                    while True:
                        msg = json.loads(await asyncio.wait_for(ws.recv(), 10))
                        if msg.get('id') == i:
                            if 'result' not in msg:
                                raise ValueError(method + ' rejected')
                            return msg['result']
                if int(await call(1, 'eth_chainId', []), 16) != 56:
                    raise ValueError('wrong chain')
                sub = await call(2, 'eth_subscribe', ['logs', filt])
                await rec.status(name, 'connected', kind='chain_ws')
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                    except ValueError:
                        continue
                    params = msg.get('params') or {}
                    if params.get('subscription') != sub:
                        continue
                    ev = params.get('result')
                    cand = fetchd.flap_candidate_from_log(ev) if isinstance(ev, dict) and not ev.get('removed') else None
                    if cand and BSC_ADDR_RE.fullmatch(cand.token):
                        await rec.event(name, cand.token,
                                        tx_hash=str(ev.get('transactionHash') or ''),
                                        log_index=str(ev.get('logIndex') or ''),
                                        block_number=int(str(ev.get('blockNumber') or '0x0'), 16),
                                        meta=cand.metadata_ref, has_metadata=bool(cand.metadata_ref),
                                        symbol=cand.symbol)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await rec.status(name, 'error', **ws_error_fields(exc))
            await asyncio.sleep(2)


async def shrine_feed(rec, name, url):
    while time.time() < rec.stop_at:
        try:
            async with websockets.connect(url, open_timeout=10, ping_interval=20,
                                          ping_timeout=20, max_size=2 << 20) as ws:
                await rec.status(name, 'connected', kind='shrine')
                async for raw in ws:
                    try:
                        ev = json.loads(raw)
                    except ValueError:
                        continue
                    if not isinstance(ev, dict) or ev.get('type') != 'new_launch':
                        continue
                    if historical_feed_event(ev.get('timestamp'), rec.start_wall):
                        continue
                    token = (ev.get('token') or '').strip()
                    if not BSC_ADDR_RE.fullmatch(token):
                        continue
                    meta = (ev.get('meta') or ev.get('metaUri') or '').strip()
                    await rec.event(name, token,
                                    tx_hash=str(ev.get('txHash') or ''),
                                    block_number=int(ev.get('blockNumber') or 0),
                                    meta=meta, has_metadata=bool(meta),
                                    protocol=str(ev.get('protocol') or ev.get('launchpad') or ''),
                                    symbol=ev.get('symbol') or '',
                                    feed_timestamp=ev.get('timestamp'))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await rec.status(name, 'error', **ws_error_fields(exc))
            await asyncio.sleep(2)


def pct(values, q):
    vals = sorted(values)
    if not vals:
        return None
    pos = (len(vals) - 1) * q / 100
    lo = int(pos)
    hi = min(len(vals) - 1, lo + 1)
    frac = pos - lo
    return round(vals[lo] * (1 - frac) + vals[hi] * frac, 3)


def dist_ms(values):
    if not values:
        return {'n': 0}
    return {'n': len(values), 'mean_ms': round(sum(values) / len(values) * 1000, 1),
            'p50_ms': round((pct(values, 50) or 0) * 1000, 1),
            'p90_ms': round((pct(values, 90) or 0) * 1000, 1)}


def analyze(events, counts, errors, connects, last_event, start_wall, measure_wall, end_wall, tie_ms):
    sources = sorted({s for rows in events.values() for s in rows} | set(counts) | set(errors) | set(connects))
    tie_s = tie_ms / 1000
    coverage = {s: sum(1 for rows in events.values() if s in rows) for s in sources}
    leader_wins = defaultdict(int)
    leader_ties = defaultdict(int)
    lag = defaultdict(list)
    pairs = defaultdict(list)
    tx_mismatch = 0
    for token, rows in sorted(events.items()):
        txs = {r.get('tx_hash') for r in rows.values() if r.get('tx_hash')}
        if len(txs) > 1:
            tx_mismatch += 1
        if len(rows) < 2:
            continue
        best = min(row['mono_ns'] for row in rows.values())
        leaders = [s for s, row in rows.items() if (row['mono_ns'] - best) / 1e9 <= tie_s]
        if len(leaders) == 1:
            leader_wins[leaders[0]] += 1
        else:
            leader_ties[','.join(sorted(leaders))] += 1
        for src, row in rows.items():
            lag[src].append((row['mono_ns'] - best) / 1e9)
        for i, a in enumerate(sources):
            for b in sources[i + 1:]:
                if a in rows and b in rows:
                    pairs[(a, b)].append((rows[b]['mono_ns'] - rows[a]['mono_ns']) / 1e9)
    pair_out = {}
    for (a, b), deltas in sorted(pairs.items()):
        first = second = tie = 0
        for delta in deltas:
            if abs(delta) <= tie_s:
                tie += 1
            elif delta > 0:
                first += 1
            else:
                second += 1
        pair_out[a + ' vs ' + b] = {
            'overlap': len(deltas), 'first_win': first, 'second_win': second, 'tie': tie,
            'positive_means_first_earlier': True,
            'delta_mean_ms': round(sum(deltas) / len(deltas) * 1000, 1),
            'delta_p10_ms': round((pct(deltas, 10) or 0) * 1000, 1),
            'delta_p50_ms': round((pct(deltas, 50) or 0) * 1000, 1),
            'delta_p90_ms': round((pct(deltas, 90) or 0) * 1000, 1),
        }
    union = len(events)
    return {
        'start_wall': start_wall, 'measure_wall': measure_wall, 'end_wall': end_wall,
        'tie_ms': tie_ms, 'union_tokens': union,
        'tokens_seen_by_2plus_sources': sum(1 for rows in events.values() if len(rows) >= 2),
        'sources': {
            s: {
                'unique_seen': coverage.get(s, 0),
                'union_coverage': round(coverage.get(s, 0) / union, 4) if union else 0,
                'raw_events': counts.get(s, 0), 'errors': errors.get(s, 0),
                'connects': connects.get(s, 0), 'last_event_wall': last_event.get(s),
                'leader_wins': leader_wins.get(s, 0),
                'lag_since_leader': dist_ms(lag.get(s, [])),
            }
            for s in sources
        },
        'leader_ties': dict(sorted(leader_ties.items())),
        'pairs': pair_out,
        'tx_hash_mismatch_tokens': tx_mismatch,
        'notes': [
            'local monotonic receipt time; no cross-machine clock comparison',
            'endpoint URLs are intentionally not written because they may contain keys',
            'coverage is relative to the post-warmup union and is biased by disconnects/source outages',
        ],
    }


def markdown(result):
    lines = ['# BSC feed race summary', '',
             '| source | unique | coverage | leader wins | errors | connects | lag P50 ms | lag P90 ms |',
             '|---|---:|---:|---:|---:|---:|---:|---:|']
    for src, row in result['sources'].items():
        lag = row['lag_since_leader']
        lines.append('| {} | {} | {:.1%} | {} | {} | {} | {} | {} |'.format(
            src, row['unique_seen'], row['union_coverage'], row['leader_wins'], row['errors'],
            row['connects'], lag.get('p50_ms', '-'), lag.get('p90_ms', '-')))
    lines += ['', '| pair | overlap | first win | second win | tie | delta P50 ms | delta P90 ms |',
              '|---|---:|---:|---:|---:|---:|---:|']
    for pair, row in result['pairs'].items():
        lines.append('| {} | {} | {} | {} | {} | {} | {} |'.format(
            pair, row['overlap'], row['first_win'], row['second_win'], row['tie'],
            row['delta_p50_ms'], row['delta_p90_ms']))
    lines += ['', 'Positive pair delta means the first source was earlier. Ties use ±{} ms.'.format(result['tie_ms'])]
    return '\n'.join(lines) + '\n'


async def snapshots(rec, args):
    while time.time() < rec.stop_at:
        await asyncio.sleep(30)
        write_outputs(rec, args, final=False)


def write_outputs(rec, args, final):
    end_wall = time.time()
    result = analyze(rec.events, rec.counts, rec.errors, rec.connects, rec.last_event,
                     rec.start_wall, rec.measure_wall, end_wall, args.tie_ms)
    result['final'] = final
    name = 'summary.final.json' if final else 'summary.partial.json'
    (rec.outdir / name).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    if final:
        (rec.outdir / 'REPORT.md').write_text(markdown(result), encoding='utf-8')
    return result


async def run(args):
    rec = Recorder(args.outdir, args.duration, args.warmup, args.tie_ms)
    tasks = []
    for name, url in args.rpc_endpoints:
        tasks.append(asyncio.create_task(chain_flap_feed(rec, name, url), name='chain:' + name))
    if args.shrine_endpoint:
        name, url = args.shrine_endpoint
        tasks.append(asyncio.create_task(shrine_feed(rec, name, url), name='shrine:' + name))
    tasks.append(asyncio.create_task(snapshots(rec, args), name='snapshots'))
    rec.write(dict(type='start', wall=rec.start_wall, duration=args.duration, warmup=args.warmup,
                   sources=[t.get_name() for t in tasks]))
    emit('feed_ab_start', wall=rec.start_wall, duration=args.duration, warmup=args.warmup,
         tie_ms=args.tie_ms, sources=[t.get_name() for t in tasks],
         rpc_sources=[name for name, _ in args.rpc_endpoints],
         shrine_enabled=bool(args.shrine_endpoint))
    try:
        await asyncio.sleep(args.duration)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        result = write_outputs(rec, args, final=True)
        rec.write(dict(type='end', wall=time.time()))
        rec.close()
        emit('feed_ab_summary', **result)


def parse_args(argv=None):
    try:
        shrine_enabled = env_flag('FEED_AB_ENABLE_SHRINE', True)
        shrine_default = os.getenv('FEED_AB_SHRINE_ENDPOINT') or 'shrine=' + DEFAULT_SHRINE
        duration_default = env_int('FEED_AB_SECONDS', 1800)
        warmup_default = env_int('FEED_AB_WARMUP_SECONDS', 20)
        tie_default = env_int('FEED_AB_TIE_MS', 20)
    except ValueError as exc:
        raise SystemExit(str(exc))
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--outdir', default=os.getenv('FEED_AB_OUTDIR', ''))
    ap.add_argument('--duration', type=int, default=duration_default)
    ap.add_argument('--warmup', type=int, default=warmup_default)
    ap.add_argument('--tie-ms', type=int, default=tie_default)
    ap.add_argument('--rpc', action='append', default=[],
                    help='standard BSC JSON-RPC WebSocket as name=wss://...; repeatable')
    ap.add_argument('--shrine', default=shrine_default,
                    help='Shrine feed as name=wss://...; use --no-shrine to disable')
    ap.add_argument('--no-shrine', action='store_true', default=not shrine_enabled)
    return ap.parse_args(argv)


def configure(args):
    if not 30 <= args.duration <= 6 * 3600 or not 0 <= args.warmup <= 300 or not 1 <= args.tie_ms <= 1000:
        raise ValueError('invalid duration/warmup/tie-ms range')
    if args.warmup >= args.duration:
        raise ValueError('warmup must be shorter than duration')
    env_rpc = os.getenv('FEED_AB_RPC_ENDPOINTS') or os.getenv('BSC_FEED_RACE_RPC', '')
    args.rpc_endpoints = endpoint_list(args.rpc, env_rpc, 'rpc')
    if not args.rpc_endpoints:
        raise ValueError('at least one --rpc name=wss://... or FEED_AB_RPC_ENDPOINTS entry is required')
    args.shrine_endpoint = None if args.no_shrine else parse_endpoint(args.shrine, 'shrine')
    names = [x[0] for x in args.rpc_endpoints]
    if args.shrine_endpoint:
        names.append(args.shrine_endpoint[0])
    if len(set(names)) != len(names):
        raise ValueError('duplicate source name')
    if not args.outdir:
        args.outdir = str(Path.cwd() / 'runs' / 'feed-ab' / time.strftime('%Y%m%d-%H%M%S', time.gmtime()))
    owned = [name for name in ('events.jsonl', 'summary.partial.json', 'summary.final.json', 'REPORT.md')
             if (Path(args.outdir) / name).exists()]
    if owned:
        raise ValueError('outdir already contains feed-ab results; choose a new directory')
    return args


def main():
    try:
        args = configure(parse_args())
    except ValueError as exc:
        emit('feed_ab_config_error', 'ERROR', reason=str(exc))
        return 2
    emit('feed_ab_configured', outdir=args.outdir, duration=args.duration, warmup=args.warmup,
         rpc_sources=[name for name, _ in args.rpc_endpoints],
         shrine_enabled=bool(args.shrine_endpoint))
    return asyncio.run(run(args))


if __name__ == '__main__':
    raise SystemExit(main())
