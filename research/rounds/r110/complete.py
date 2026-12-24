import service, tempfile,time,json,hashlib,http.client
from pathlib import Path
c=json.loads(Path('runs/r110/check.json').read_text())['cid']
assert service.root(c)==c
service.BIN=Path('runs/r110/bin').resolve()
d=Path(tempfile.mkdtemp(dir=service.BIN.parent))
with service.node(d) as (info,api,acc,*_):
    time.sleep(5)
    h=http.client.HTTPConnection(info['gateway'],timeout=12)
    t=time.monotonic()
    try:
        h.request('GET','/ipfs/'+c)
        r=h.getresponse()
        data=r.read((5<<20)+1)
        assert r.status==200 and r.length in (None,0) and 0<len(data)<=5<<20
        print(json.dumps(dict(cid=c,ms=round(1000*(time.monotonic()-t)),bytes=len(data),sha256=hashlib.sha256(data).hexdigest(),image=bool(service.f.looks_like_image(data)),run=d.name)))
    finally:h.close()
