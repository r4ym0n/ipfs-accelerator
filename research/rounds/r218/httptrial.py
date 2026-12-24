import json,http.client,time,hashlib,base64
def digest(c):
    if c.startswith('Qm'):
        n=0
        for k in c:n=n*58+'123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'.index(k)
        return n.to_bytes(34,'big')[2:]
    return base64.b32decode(c[1:].upper()+'======')[-32:]
for c in open('ids').read().split():
    t=time.monotonic()
    h=http.client.HTTPSConnection('gateway-v3.pinata.cloud',timeout=5)
    status=None
    ok=False
    try:
        h.request('GET','/ipfs/'+c+'?format=raw',headers={'Accept':'application/vnd.ipld.raw','User-Agent':'ipfs-accelerator-lab/0.3'})
        r=h.getresponse()
        status=r.status
        if status==200:ok=hashlib.sha256(r.read(4*1024*1024+1)).digest()==digest(c)
    except Exception as e:status=type(e).__name__
    finally:h.close()
    print(json.dumps([c,status,ok,round(1000*(time.monotonic()-t))]),flush=True)
    if status in (401,403,429):break
    time.sleep(.4)
