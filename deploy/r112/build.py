from pathlib import Path
s=Path('runs/r109/run.py').read_text()
key="t0=r['t0'],meta=r['meta'])"
assert s.count(key)==1
Path('runs/r112/run.py').write_text(s.replace(key,"t0=r['t0'],meta=r['meta'],uri_kind=r['uri_kind'])"))
