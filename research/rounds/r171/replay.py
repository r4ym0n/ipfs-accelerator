"""Warm replay of the 7 known public launch ids, separately from live experiments."""
import time,json
import watch as w
w.REUSE=True
w.PREFETCH=True
for e in map(json.loads,open('runs/r171/fast.jsonl')):
    if 'event' not in e:continue
    t=time.monotonic()
    r,path=w.lookup(t,e['event'],e['ref'],'id')
    if not path or not r.get('bound') or not r.get('id_match'):
        w.log(dict(ok=False))
        if w.BLOCK.is_set():break
        continue
    x=w.prefetch(t,path)[0]
    w.log(dict(ok=bool(x.get('done')),ready=r['ms'],reuse=r['reuse'],shared=x.get('shared',False),done=x.get('done')))
    time.sleep(.4)
