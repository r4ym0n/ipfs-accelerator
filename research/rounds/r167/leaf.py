"""R167 pinned, pre-resolved first leaf for R162 case 3. No full image read."""
import sys,base64,time,hashlib,io,json
from preview import first_scan
from PIL import Image
sys.path.insert(0,'research/rounds/r166')
from probe166 import get
leaf='bafkreiamvmnsyyzekqvq3gjrfzsq6cqdhhtgvtalortna5ee3qy6nng7rq'
start=time.monotonic()
r,b=get('ipfs.filebase.io','/ipfs/'+leaf+'?format=raw',262144,{'Accept':'application/vnd.ipld.raw'})
cid=base64.b32decode(leaf[1:].upper()+'======')
if r.get('status')!=200 or cid!=b'\x01\x55\x12\x20'+hashlib.sha256(b).digest():
    raise ValueError(r.get('status'))
im=first_scan(b)
im.thumbnail((64,64),Image.Resampling.LANCZOS)
out=io.BytesIO()
im.save(out,'WEBP',quality=75)
print(json.dumps(dict(net_ms=r['ms'],n=len(b),webp=len(out.getvalue()),total_ms=round(1000*(time.monotonic()-start)))))
