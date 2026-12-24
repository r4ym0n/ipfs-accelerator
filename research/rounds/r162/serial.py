"""Run in a fresh R163 lab directory, using R160 probe's process teardown."""
import json, time, hashlib, probe
from resolve import addresses,fetch,ipfs
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
rows = {r['address']:r for r in map(json.loads,Path('../r162/ids.jsonl').read_text().splitlines())}
digests = {r['i']:r['sha'] for r in map(json.loads,Path('../r162/dag.jsonl').read_text().splitlines())}
probe.ids = [rows[a][k] for k in ('image','meta') for a in addresses[:4]]
metadata = [fetch('https://flap.mypinata.cloud/ipfs/'+c) for c in probe.ids[4:]]

def pair(i,arm):
    if i>=4:
        return
    for phase in ('cold','repeat'):
        start=time.monotonic()
        meta=probe.request(i+4,arm,phase)
        data=metadata[i]
        if meta.get('sha')!=hashlib.sha256(data).hexdigest():
            return
        # Parse a byte-identical copy only after receiving the full metadata.
        if ipfs(json.loads(data)['image'])!=(probe.ids[i],''):
            raise ValueError('mapping')
        image=probe.request(i,arm,phase)
        ok=image.get('sha')==digests[i+1]
        print(json.dumps(dict(case=i+1,phase=phase,arm=arm,ok=ok,ms=round(1000*(time.monotonic()-start),1))),flush=True)
        if not ok:
            return
probe.pair=pair
probe.run()
