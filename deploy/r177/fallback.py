import json,hashlib,http.client,time,base64
from dag import fields
from live import valid,pixels
ids=open('runs/r177/ids').read().splitlines()
for i in [29,1]:
    c=ids[i-1]
    h=http.client.HTTPSConnection('ipfs.filebase.io',timeout=5)
    start=time.monotonic()
    x={'i':i}
    try:
        h.request('GET','/ipfs/'+c+'?format=raw',headers={'Accept':'application/vnd.ipld.raw','User-Agent':'ipfs-accelerator-lab/0.2'})
        r=h.getresponse()
        x['status']=r.status
        if r.status in (403,401,429):break
        if r.status!=200:continue
        b=r.read(1<<20)
        if c.startswith('Qm'):
            v=0
            for ch in c:v=v*58+'123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'.index(ch)
            if v.to_bytes(34,'big')!=b'\x12\x20'+hashlib.sha256(b).digest():raise ValueError()
            node=list(fields(b))
            if len(node)!=1 or node[0][0]!=1:raise ValueError()
            f=dict(fields(node[0][1]))
            b=f[2]
            if f[1]!=2 or f[3]!=len(b):raise ValueError()
        elif not valid(c,b):raise ValueError()
        x.update(fmt=pixels(b)[1],n=len(b),sha=hashlib.sha256(b).hexdigest())
    except Exception as e:x['error']=type(e).__name__
    finally:
        h.close()
        x.update(ms=round((time.monotonic()-start)*1000,1))
        print(json.dumps(x))
    time.sleep(.6)
