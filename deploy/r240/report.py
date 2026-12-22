"""Offline counts only. A triggered request is not a successful rescue."""
from tail import readrows
from collections import Counter

events=readrows('runs/r240/events.jsonl')
replay=readrows('runs/r240/replay.jsonl')
assert len(replay)==sum(r['slow'] for r in events)
print('timeout stages',Counter(r['stage'] for r in events if r['timeout']))
for ms in [600,1000,1500,2000]:
    triggered=[r for r in events if (r['meta_ms'] or r['ms'])>ms or
               (r['meta_ms'] is not None and r['ms']-r['meta_ms']>ms)]
    print('stage threshold',ms,len(triggered),sum(r['slow'] for r in triggered),sum(r['timeout'] for r in triggered))
b=[r for r in events if r['phase'].startswith('B')]
miss=[r for r in b if r['early'] and r['early'][0]<=600 and r['early'][1]=='no_verified_block']
print('direct miss by 600 ms',len(miss),len(b),sum(r['slow'] for r in miss),sum(r['timeout'] for r in miss))
for r in b:
    if r['timeout']:
        print('B timeout',r['cid'],r['early'],r['ready'])
for stage in ['meta','image','done']:
    group=[r for r in replay if r['original']==stage]
    success=[r for r in group if r['stage']=='done']
    print('original stage',stage,'replay',len(success),len(group),[r['ms'] for r in success])
