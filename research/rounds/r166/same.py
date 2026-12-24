from probe166 import CASES,get
import json,hashlib
from pathlib import Path
for i in (3,2):
    cid,digest=CASES[i-1]
    for limit in ([65536,0,0,65536] if i==3 else [0,65536]):
        x,b=get('ipfs.filebase.io','/ipfs/'+cid,limit or (8<<20),{'Range':'bytes=0-65535'} if limit else {})
        full=Path('runs/r166/%d.full'%i).read_bytes()
        x.update(i=i,limit=limit,match=hashlib.sha256(full).hexdigest()==digest and b==(full[:limit] if limit else full))
        x.pop('sha',None)
        print(json.dumps(x),flush=True)
        if x.get('status') in (401,403,429):raise SystemExit
