"""Compare dispatch with identical public metadata events, separate disposable SQLite databases."""
import json
import math
import queue
import sys
import tempfile
import time
from pathlib import Path
import fetchd as f
from service import FieldStore


def replay(rows):
    with tempfile.TemporaryDirectory() as d:
        stores = [f.Store(str(Path(d)/'old.sqlite')),FieldStore(str(Path(d)/'new.sqlite')),FieldStore(str(Path(d)/'batch.sqlite'))]
        samples = [[],[],[]]
        q = queue.Queue()
        for i,(mint,meta) in enumerate(rows):
            c = f.Candidate('pumpdev','solana',mint,mint,'',metadata_ref='ipfs://'+meta,seen_ms=f.now_ms())
            for k in range(3):
                arm = (i+k)%3
                store = stores[arm]
                start = time.perf_counter_ns()
                if arm == 2:
                    accepted = store.admit(q,c)
                else:
                    store.incr('feed_mints')
                    accepted = f.emit_candidate(q,store,'pumpdev',c)
                if not accepted:
                    raise RuntimeError('unexpected duplicate')
                q.get_nowait()
                samples[arm].append((time.perf_counter_ns()-start)/1e6)
        for store in stores:
            store.db.close()
        for k,values in zip(['delete_full','wal_full','wal_full_batch'],samples):
            values.sort()
            print(k,len(values),[round(values[math.ceil(len(values)*p)-1],3) for p in (.5,.95)])


if __name__=='__main__':
    rows = {}
    for line in sys.stdin:
        try:
            r=json.loads(line)
        except ValueError:
            continue
        if r['event']=='preheat' and r.get('meta_cid'):
            rows.setdefault(r['mint'],r['meta_cid'])
    replay(rows.items())
