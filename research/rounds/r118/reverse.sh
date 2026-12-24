set -eu
root=$PWD
cd runs/r118
python3 - <<'PY'
from pathlib import Path
import json
p,=Path.cwd().glob('std-*')
rows=list(map(json.loads,(p/'events.jsonl').open()))
assert len(rows)>0
assert not any(x.get('kind')=='feed_error' or x.get('error') in ('401','403','429') for x in rows)
for trace in p.glob('*/demand/peer.jsonl'):
    assert not any(x.get('code') in (401,403,429) for x in map(json.loads,trace.open()))
PY
PYTHONPATH=$root/research/rounds/r70:$root/research/rounds/r96 "$root/.venv/bin/python" -B "$root/research/rounds/r118/run.py" 75 rev
