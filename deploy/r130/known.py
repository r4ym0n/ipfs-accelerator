"""Labelled R125 validation after the observation window. Input to probe is only the hash."""
import probe,json
from pathlib import Path
def sample():
    a=Path('/opt/lab124')
    known={k for r in map(json.loads,(a/'ads.jsonl').read_text().splitlines()) for k in r.get('mh',[])}
    d,=a.glob('std-*')
    roles={}
    for r in map(json.loads,(d/'events.jsonl').read_text().splitlines()):
        if r.get('arm')!='race' or not r.get('ok'):continue
        for k in ['meta','image']:
            c=probe.f.decode_cid(r.get(k) or '')
            if c and c[1]==18:
                key='1220'+c[2].hex()
                if key in known:roles[key]=k
    for key,role in sorted(roles.items()):yield key,role,probe.time.time()
if __name__=='__main__':
    for name in ['small','blind']:
        if any(x.get('status') in (401,403,429) for x in map(json.loads,Path(name+'.jsonl').read_text().splitlines())):raise SystemExit('limit')
    probe.run(sample())
