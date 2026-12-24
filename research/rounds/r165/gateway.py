"""Compare path-preserving public gateways against R161 verified digests."""
import sys,time,json
sys.path.insert(0,'research/rounds/r166')
from paths import cases
from probe166 import get

for r in cases:
    if '--filebase-only' in sys.argv and r['i']!=8:continue
    if '--other-four' in sys.argv and r['i']==8:continue
    host='ipfs.filebase.io' if r['i']==8 or '--other-four' in sys.argv else 'gateway-v3.pinata.cloud'
    start=time.monotonic()
    x=dict(i=r['i'])
    m,b=get(host,'/ipfs/'+r['root']+'/'+r['name'],65536)
    x.update(meta=m.get('status'),meta_ms=m['ms'])
    if m.get('sha')==r['meta_sha']:
        target=r['image']+r['path']
        ref=json.loads(b)['image'].split('?')[0]
        if ref==target or ref.endswith('/'+target):
            f,data=get(host,'/ipfs/'+target,2<<20)
            x.update(image=f.get('status'),ok=f.get('sha')==r['sha'])
    x['ms']=round((time.monotonic()-start)*1000)
    print(json.dumps(x),flush=True)
    if any(x.get(k) in (401,403,429) for k in ('meta','image')):break
    time.sleep(.4)
