"""Optional passive Bitswap wantlist intake. The wantsniff Go sidecar emits one
NDJSON row per unique sha2-256 want multihash; rows feed the shared probe
pipeline at higher priority than IPNI entries because a want means a peer is
fetching the content right now, typically seconds before ordinary chain log
subscriptions deliver the event. Rows are never token-bound: classification
and speculative admission happen only through the normal probe path."""
import json
import os
import subprocess
import threading
import time

import watch
from telemetry import emit


def eligible_mh(row):
    mh = row.get('mh') or ''
    return mh if len(mh) == 68 and mh.startswith('1220') else ''


def feed_lines(lines, tracker, stats, halt):
    """Testable core: offer each eligible want row to the probe tracker."""
    for line in lines:
        if halt.is_set():
            return
        try:
            row = json.loads(line)
        except (ValueError, TypeError):
            stats['wantsniff_bad_line'] += 1
            continue
        rtype = row.get('type')
        if rtype == 'pump_meta':
            mh = eligible_mh(row)
            if mh:
                stats['wantsniff_validated_offered'] += 1
                offer = {'mh': [mh], 'ad': 'wantsniff', 'page': 0, 'depth': -1,
                         'validated': 'pump_meta', 'cid': row.get('cid') or ''}
                if row.get('image'):
                    offer['image'] = row['image']
                tracker.offer_page(offer)
            continue
        if rtype == 'pump_image':
            mh = eligible_mh(row)
            if mh:
                stats['wantsniff_validated_offered'] += 1
                tracker.offer_page({'mh': [mh], 'ad': 'wantsniff', 'page': 0, 'depth': -1,
                                    'validated': 'pump_image', 'cid': row.get('cid') or ''})
            continue
        if rtype != 'want':
            continue
        mh = eligible_mh(row)
        if not mh:
            stats['wantsniff_ineligible'] += 1
            continue
        stats['wantsniff_offered'] += 1
        tracker.offer_page({'mh': [mh], 'ad': 'wantsniff', 'page': 0, 'depth': -1})


class Reader(threading.Thread):
    """Supervised wantsniff subprocess reader. Restarts with backoff on exit."""

    def __init__(self, tracker, stats, binary=None):
        super().__init__(daemon=True, name='wantsniff-reader')
        self.tracker = tracker
        self.stats = stats
        self.binary = binary or os.getenv('INTAKE_WANTSNIFF_BIN', '/app/wantsniff')

    def run(self):
        backoff = 1.0
        while not watch.halt.is_set():
            tracker = self.tracker
            try:
                proc = subprocess.Popen([self.binary], stdout=subprocess.PIPE,
                                        stderr=subprocess.DEVNULL, text=True)
            except OSError as exc:
                self.stats['wantsniff_spawn_error'] += 1
                emit('wantsniff_error', reason=type(exc).__name__)
                watch.halt.wait(min(backoff, 30))
                backoff = min(backoff * 2, 30)
                continue
            self.stats['wantsniff_started'] += 1
            emit('wantsniff_started', pid=proc.pid)
            backoff = 1.0
            try:
                feed_lines(proc.stdout, tracker, self.stats, watch.halt)
            except Exception:  # noqa: BLE001
                self.stats['wantsniff_read_error'] += 1
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        proc.kill()
            if not watch.halt.is_set():
                self.stats['wantsniff_restart'] += 1
                watch.halt.wait(min(backoff, 30))
                backoff = min(backoff * 2, 30)


def enabled():
    return os.getenv('INTAKE_WANTSNIFF_ENABLED', '1') == '1'
