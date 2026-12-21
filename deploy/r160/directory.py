import base64,collections,hashlib,http.client,json,re,socket,subprocess,time,tempfile,urllib.parse
from pathlib import Path
import fetchd as f
from probe import ids,classify
from details import fields,details

def linkcid(raw):
    parsed,end=f.parse_cid_bytes(raw)
    assert end==len(raw)
    if raw.startswith(b'\x12\x20'):
        n=int.from_bytes(raw,'big')
        s=''
        while n:n,d=divmod(n,58);s=f.B58_ALPHABET[d]+s
        return s
    return 'b'+base64.b32encode(raw).decode().lower().rstrip('=')

def getblock(c,i):
    h=http.client.HTTPSConnection('ipfs.filebase.io' if i==8 else 'gateway-v3.pinata.cloud',timeout=9)
    try:
        h.request('GET','/ipfs/'+c+'?format=raw',headers={'Accept':'application/vnd.ipld.raw','User-Agent':'ipfs-accelerator-lab/0.2'})
        r=h.getresponse()
        b=r.read(4194305)
        if r.status!=200 or not f.verify_block(f.decode_cid(c),b):
            raise ValueError(r.status)
        return b
    finally:h.close()

def put(c,b):
    body,headers=f.multipart_file(b,'block')
    opts='format=v0' if c.startswith('Qm') else 'cid-codec='+('raw' if f.decode_cid(c)[0]==85 else 'dag-pb')
    r=json.loads(f.ipfs_api('http://127.0.0.1:39657','block/put?pin=false&mhtype=sha2-256&'+opts,body,headers,timeout=5))
    assert f.same_cid(r['Key'],c)

def links(b):
    for k,x in fields(b):
        if k==2:
            p=dict(fields(x))
            yield p.get(2,b'').decode('utf8','replace'),linkcid(p[1])

def read(path):
    h=http.client.HTTPConnection('127.0.0.1',39656,timeout=4)
    t=time.monotonic()
    try:
        h.request('GET',path)
        r=h.getresponse()
        d=r.read(4194305)
        return dict(status=r.status,kind=classify(d),mime=r.getheader('Content-Type'),bytes=len(d),slash=r.getheader('Location','').endswith('/'),ms=round(1000*(time.monotonic()-t),1),sha=hashlib.sha256(d).hexdigest() if r.status==200 else None)
    finally:h.close()

def sample(i):
    c=ids[i-1]
    d=getblock(c,i)
    put(c,d)
    root='/ipfs/'+c
    x=dict(i=i,root_bytes=len(d),bare=read(root),slash=read(root+'/'))
    for depth in range(4):
        a=list(links(d))
        shard=dict(fields(dict(fields(d))[1]))[1]==5
        if not shard:break
        if any(len(n)>2 for n,k in a):
            a=[(n[2:],k) for n,k in a if len(n)>2]
            break
        k=a[0][1]
        d=getblock(k,i)
        put(k,d)
    def ext(n):
        e=n.rsplit('.',1)[-1].lower()
        return e if e in ('json','png','jpg','jpeg','gif','webp','svg','mp4','txt','html') else 'other'
    x.update(depth=depth,entries=len(a),types=dict(collections.Counter(ext(n) for n,k in a)))
    print(json.dumps(x),flush=True)
    for n,k in a:
        if not re.fullmatch('[a-zA-Z0-9_. -]{1,150}',n) or n in ('.','..'):continue
        d=getblock(k,i)
        put(k,d)
        info=details(k,d)
        v=read(root+'/'+urllib.parse.quote(n))
        print(json.dumps(dict(i=i,child=info,ext=ext(n),via_path=v,match=v['status']==200 and v['sha']==info.get('sha',hashlib.sha256(d).hexdigest()))),flush=True)
        break

if __name__=='__main__':
    for port in (39656,39657):
        with socket.socket() as s:s.bind(('127.0.0.1',port))
    wd=Path(tempfile.mkdtemp(dir='runs/r160'))
    with open(wd/'node.log','w') as log:
        p=subprocess.Popen([str(Path('runs/r154/offline').resolve())],cwd=wd,stdout=log,stderr=log)
        try:
            time.sleep(2)
            assert p.poll() is None
            for i in [4,6,7,2,8]:
                try:sample(i)
                except Exception as e:print(json.dumps(dict(i=i,error=type(e).__name__,status=e.args[0] if isinstance(e,ValueError) and e.args and isinstance(e.args[0],int) else None)),flush=True)
        finally:
            p.terminate()
            p.wait(10)
