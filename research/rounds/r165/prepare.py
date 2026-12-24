"""Recover R161 lab fixtures ONLY. Never choose a directory entry for a user."""
from pathlib import Path
import subprocess
source = Path('research/rounds/r161/full.py').read_text()
source = source.replace("key = next(k for n,k", "name,key = next((n,k) for n,k")
source = source.replace("meta = json.loads(file(key))", """raw = file(key)
        import hashlib
        out.update(root=ids[i-1], name=name, meta_sha=hashlib.sha256(raw).hexdigest())
        meta = json.loads(raw)""").replace("out['metadata_ms'] =", "out.update(image=cid,path=path); out['metadata_ms'] =")
source = source.replace("out.update(kind=classify(img)", "out.update(sha=hashlib.sha256(img).hexdigest(),kind=classify(img)")
Path('runs/r165/fixtures.py').write_text(source)
