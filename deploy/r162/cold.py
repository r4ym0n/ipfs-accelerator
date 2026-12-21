import json,probe
from resolve import addresses
from pathlib import Path
rows={r['address']:r for r in map(json.loads,Path('ids.jsonl').read_text().splitlines())}
probe.ids=[rows[a][k] for k in ('image','meta') for a in addresses[:4]]+probe.ids[8:]
probe.run()
