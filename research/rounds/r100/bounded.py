from pathlib import Path
import json
src=Path('research/experiments/probe/dht.go').resolve()
out=Path('runs/r100').resolve()
s=src.read_text().replace('60*time.Second','70*time.Second').replace('15*time.Second','5*time.Second')
(out/'limit.go').write_text(s)
(out/'overlay.json').write_text(json.dumps({'Replace':{str(src):str(out/'limit.go')}}))
