"""Historical test with exact reference prefix from R166. Never infer CID integrity from Range."""
import sys,base64,time,hashlib,io,json
from preview import first_scan
from PIL import Image
sys.path.insert(0,'research/rounds/r166')
from probe166 import get
from probe166 import CASES
cid=CASES[2][0]
start=time.monotonic()
r,b=get("ipfs.filebase.io","/ipfs/"+cid,65536,{"Range":"bytes=0-65535"})
if r.get('status')!=206 or len(b)!=65536:raise ValueError("prefix")
im=first_scan(b)
if im is None:raise ValueError('no complete scan')
im.thumbnail((64,64),Image.Resampling.LANCZOS)
out=io.BytesIO()
im.save(out,'WEBP',quality=75)
print(json.dumps(dict(sha=hashlib.sha256(b).hexdigest(),net_ms=r['ms'],n=len(b),webp=len(out.getvalue()),total_ms=round(1000*(time.monotonic()-start)))))
