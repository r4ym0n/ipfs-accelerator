from pathlib import Path
from collections import Counter
import json,sys
for d in map(Path,sys.argv[1:]):
    data=list(map(json.loads,(d/'pool/demand/peer.jsonl').read_text().splitlines()))
    print(d.name,Counter((x['http'],x['code']) for x in data if 'http' in x),Counter(x['winner'][:6] for x in data if 'winner' in x),sum(x['size'] for x in data if x.get('http')=='verified'))
