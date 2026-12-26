"""R272 production-shaped /head IPNI shadow measurement.

Reuses the R247/R248 isolated Kubo probe and PumpDev baseline harness, but replaces
cid.contact scan-status input with the same direct public /head watcher used by
services/field. Defaults match the production intake tuner values.
"""
import os
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '../../..'))
sys.path.insert(0, os.path.join(ROOT, 'research/rounds/r247'))
sys.path.insert(0, os.path.join(ROOT, 'research/rounds/r246'))
sys.path.insert(0, os.path.join(ROOT, 'services/field'))

def runtime():
    import full_shadow as shadow
    import watch
    return shadow, watch


def production_scan_loop(seconds, state, probeq, stop):
    """Adapt services/field watch.py callbacks to the R247 scan_page format."""
    shadow, watch = runtime()
    watch.halt.clear()

    def capture(kind, **row):
        now = time.time()
        if kind == 'ad':
            shadow.emit({
                'kind': 'scan_ad', 't': now, 'ad': row.get('key'), 'source': 'public_head',
                'provider': watch.peer, 'depth': row.get('depth', 0), 'remove': bool(row.get('remove')),
            })
            return
        if kind == 'page_error':
            shadow.emit({'kind': 'scan_page_error', 't': now, 'ad': row.get('ad'), 'error': row.get('reason')})
            return
        if kind != 'page':
            return
        hashes = row.get('mh') or []
        shadow.emit({
            'kind': 'scan_page', 't': now, 'ad': row.get('ad'), 'entries': row.get('key'),
            'page': row.get('page', 0), 'n': len(hashes), 'object_bytes': row.get('n'), 'mh': hashes,
            'last_modified': '', 'depth': row.get('depth', 0),
        })
        for mh in hashes:
            state.consider(mh, {
                'mh': mh, 't': now, 'ad': row.get('ad'), 'entries': row.get('key'),
                'page': row.get('page', 0), 'depth': row.get('depth', 0), 'last_modified': '',
            }, probeq)

    watch.log = capture
    watch.run(seconds)
    shadow.emit({'kind': 'scan_end', 't': time.time(), 'ads': len(state.ads), 'scanner': 'public_head'})


def production_probe_priority(self, info):
    # full_shadow drains with a float('inf') sentinel, so keep priorities numeric.
    return info.get('depth', 0) * 1e12 - info.get('t', 0)


def main():
    os.environ.setdefault('INTAKE_IPNI_BACKFILL_ADS', '24')
    shadow, _watch = runtime()
    shadow.base.scan_loop = production_scan_loop
    shadow.State.probe_priority = production_probe_priority
    shadow.main(
        int(sys.argv[1]) if len(sys.argv) > 1 else 600,
        sys.argv[2] if len(sys.argv) > 2 else 'runs/r272/production-shadow.jsonl',
        int(sys.argv[3]) if len(sys.argv) > 3 else 24,
        int(sys.argv[4]) if len(sys.argv) > 4 else 16,
        float(sys.argv[5]) if len(sys.argv) > 5 else 16.0,
        int(sys.argv[6]) if len(sys.argv) > 6 else 60,
        sys.argv[7] if len(sys.argv) > 7 else 'bitswap',
        int(sys.argv[8]) if len(sys.argv) > 8 else 4,
        'r272',
    )


if __name__ == '__main__':
    main()
