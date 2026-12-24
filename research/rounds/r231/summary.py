"""Count all requested IDs, including rejects and timeouts."""
from collections import Counter
import json
import math
import statistics
from pathlib import Path

import os
base=Path('runs')/os.getenv('LAB_ROUND','r231')

def rows(file):
    for line in (base/file).read_text().splitlines():
        if line.startswith('{'):
            yield json.loads(line)

def report(times, paired=False):
    times=sorted(times)
    n=len(times)
    if not n:
        return 'empty'
    return dict(n=n,within={s:sum(t<=s*1000 for t in times) for s in [.5,1,3,5,10]},
                percentiles=[statistics.median(times) if paired else times[math.ceil(n*.5)-1]]+[times[math.ceil(n*q)-1] for q in [.95,.99]])

history=[r for r in rows('replay.log') if 'kind' in r]
assert len({r['cid'] for r in history})==len(history)==50
print('history',Counter(r['kind'] for r in history),Counter(r.get('status') for r in history),Counter(r.get('winner') for r in history))
repeats=[r['repeat'] for r in history if 'repeat' in r]
if repeats:
    print('replay', Counter((r['flight'],r['matched']) for r in repeats),report([r['ms'] if r['matched'] else math.inf for r in repeats]))
for prefix in ('','Qm','bafk','bafy'):
    print(prefix,report([r['ms'] if r['kind'] not in ('json','failed') else math.inf for r in history if r['cid'].startswith(prefix)]))
if (base/'without-pin.log').exists(): print('preflight',Counter((r.get('reason'),r.get('ok')) for r in rows('without-pin.log') if r.get('event')=='preheat'))
if (base/'live.log').exists() and (base/'full.log').exists():
    pairs=[r for r in rows('live.log') if r.get('event')=='ab_pair']
    for arm in ['A','B']:
        print(arm,report([r[arm]['ms'] if r[arm].get('decoded') and not r[arm].get('error') else math.inf for r in pairs],paired=True))
    for r in rows('live.log'):
        if r.get('event')=='ab_summary':
            print(r)
    print('preheat',Counter((r.get('reason'),r.get('ok')) for r in rows('full.log') if r.get('event')=='preheat'))
    for r in rows('full.log'):
        if r.get('event')=='advertisements':
            print(r)
    logs=list(rows('full.log'))
    speculative={r['cid'] for r in logs if r.get('origin')=='speculative' and r.get('write_ok')}
    metadata={r['meta_cid'] for r in logs if r.get('event')=='preheat' and r.get('meta_cid')}
    print('candidate writes, distinct BSC metadata, exact CID overlap',len(speculative),len(metadata),len(speculative & metadata))
