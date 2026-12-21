from probe166 import CASES,get,quote
import hashlib, json, time
from pathlib import Path

for i,(cid,_) in enumerate(CASES,1):
    src='https://flap.mypinata.cloud/ipfs/'+cid
    x,b=get('flap.sh','/_next/image?url='+quote(src,safe='')+'&w=64&q=75',262144,{'Accept':'image/webp'})
    print(json.dumps(dict(i=i,status=x.get('status'),ms=x['ms'],same=b==Path('runs/r166/%d.small'%i).read_bytes())),flush=True)
    if x.get('status') in (401,403,429):break
    time.sleep(.5)
