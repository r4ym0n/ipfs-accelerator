"""Offline CAR v1 experiment. Only supports our flat UnixFS fixture."""
import hashlib, io, random, socket, struct, subprocess, sys, zlib
from pathlib import Path

def png(n):
    def chunk(t,b):
        return struct.pack(">I",len(b))+t+b+struct.pack(">I",zlib.crc32(t+b))
    rng=random.Random(n)
    data=b''.join(b'\0'+rng.randbytes(n*3) for _ in range(n))
    return (b'\x89PNG\r\n\x1a\n'+chunk(b'IHDR',struct.pack(">IIBBBBB",n,n,8,2,0,0,0))
            +chunk(b'IDAT',zlib.compress(data))+chunk(b'IEND',b''))

def var(i):
    return bytes([i]) if i<128 else bytes([128+i%128])+var(i>>7)
def frame(b):
    return var(len(b))+b
def cid(b,codec=85):
    return bytes([1,codec,18,32])+hashlib.sha256(b).digest()
def root(blocks):
    meta=b'\x08\x02\x18'+var(sum(map(len,blocks)))+b''.join(b'\x20'+var(len(b)) for b in blocks)
    links=[b'\x12'+frame(b'\x0a'+frame(cid(b))+b'\x12\x00\x18'+var(len(b))) for b in blocks]
    return b''.join(links)+b'\x0a'+frame(meta)
def header(r):
    return b'\xa2eroots\x81\xd8\x2a\x58\x25\x00'+r+b'gversion\x01'
def read(f):
    n=0
    for i in range(5):
        a=f.read(1)
        if not a and i==0:return None
        if not a:raise ValueError('truncated')
        n|=(a[0]&127)<<(7*i)
        if a[0]<128:break
    else:raise ValueError('length')
    if n>300000:raise ValueError('size')
    b=f.read(n)
    if len(b)!=n:raise ValueError('short')
    return b
def restore(data,r):
    f=io.BytesIO(data)
    if read(f)!=header(r):raise ValueError('root')
    db={}
    while (b:=read(f)) is not None:
        if len(b)<36 or cid(b[36:],b[1])!=b[:36]:raise ValueError('hash')
        db[b[:36]]=b[36:]
    links=io.BytesIO(db[r])
    blocks=[]
    while links.read(1)==b'\x12':
        link=io.BytesIO(read(links))
        if link.read(1)!=b'\x0a':raise ValueError('link')
        blocks.append(db[read(link)])
    if root(blocks)!=db[r]:raise ValueError('DAG')
    return b''.join(blocks)
def receiver(r):
    with socket.socket() as s:
        s.settimeout(10)
        s.bind(('127.0.0.1',0));s.listen()
        print(s.getsockname()[1],flush=True)
        c,_=s.accept()
        with c,c.makefile('rb') as f:
            c.settimeout(10)
            data=f.read(2000000)
    try:print(hashlib.sha256(restore(data,r)).hexdigest())
    except KeyError:print('missing')
    except ValueError as e:print(e)
def test(n):
    img=png(n)
    blocks=[img[i:i+262144] for i in range(0,len(img),262144)]
    rb=root(blocks);r=cid(rb,112)
    parts=[frame(header(r)),frame(r+rb)]+[frame(cid(b)+b) for b in blocks]
    car=b''.join(parts)
    for data,want in [(car,hashlib.sha256(img).hexdigest()),(b''.join(parts[:-1]),'missing'),
                      (car[:-1]+bytes([car[-1]^1]),'hash')]:
        with subprocess.Popen([sys.executable,__file__,'receive',r.hex()],stdout=subprocess.PIPE,text=True) as p:
            with socket.create_connection(('127.0.0.1',int(p.stdout.readline())),5) as c:c.sendall(data)
            got=p.communicate(timeout=12)[0].strip()
            if p.returncode or got!=want:raise RuntimeError((got,want))
            print('PASS',len(img),got)
if __name__=='__main__':
    if len(sys.argv)==1:
        test(100);test(600)
    elif sys.argv[1]=='receive':receiver(bytes.fromhex(sys.argv[2]))
    elif sys.argv[1]=='fixture':Path(sys.argv[2]).write_bytes(png(600))
