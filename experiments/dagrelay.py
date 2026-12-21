"""Limited raw and UnixFS file traversal, with CAR v1 delivery to an isolated Kubo."""
import os,base64,hashlib,io,json,subprocess,time,threading,sys
from pathlib import Path
from contextlib import contextmanager
from realtime import run,image
from relay import frame
from resolve import parse

B58='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
MAX=4*1024*1024
def check(test,why):
    if not test:raise ValueError(why)

def binary(c):
    if c.startswith('Qm'):
        n=0
        for x in c:n=n*58+B58.index(x)
        b=n.to_bytes(34,'big')
    else:
        check(c.startswith('b'),'base')
        b=base64.b32decode(c[1:].upper()+'='*(-len(c[1:])%8))
    check(label(b)==c,'noncanonical')
    return b

def label(b):
    if len(b)==34 and b[:2]==b'\x12\x20':
        n=int.from_bytes(b,'big');s=''
        while n:n,i=divmod(n,58);s=B58[i]+s
        return s
    check(len(b)==36 and b[:2] in (b'\x01\x55',b'\x01\x70') and b[2:4]==b'\x12\x20','codec')
    return 'b'+base64.b32encode(b).decode().rstrip('=').lower()

def varint(f):
    n=0
    for i in range(10):
        b=f.read(1)
        check(b,'truncated')
        n|=(b[0]&127)<<(7*i)
        if b[0]<128:return n
    raise ValueError('varint')

def fields(buf):
    f=io.BytesIO(buf);d={}
    while f.tell()<len(buf):
        key=varint(f)
        if key&7==0:v=varint(f)
        elif key&7==2:
            n=varint(f);check(n<=len(buf)-f.tell(),'truncated');v=f.read(n)
        else:raise ValueError('wire')
        d.setdefault(key>>3,[]).append(v)
        check(len(d)<=32 and len(d[key>>3])<=128,'field_limit')
    return d

def file_car(c,fetch,limit=MAX):
    root=binary(c);blocks={};data=bytearray();budget=limit;visits=0
    def walk(b,level):
        nonlocal budget,visits
        visits+=1
        check(level<=8 and visits<=64,'dag_limit')
        name=label(b)
        if b not in blocks:
            raw=fetch(name)
            check(hashlib.sha256(raw).digest()==b[-32:],'hash')
            budget-=len(raw);check(budget>=0,'size')
            blocks[b]=raw
        raw=blocks[b];start=len(data)
        if b[:2]==b'\x01\x55':
            data.extend(raw)
        else:
            node=fields(raw);f=fields(node[1][0])
            check(f[1] in ([2],[0]),'not_file')
            data.extend(f.get(2,[b''])[0])
            for link in node.get(2,[]):walk(fields(link)[1][0],level+1)
            check(3 not in f or f[3]==[len(data)-start],'file_size')
        check(len(data)<=limit,'size')
    walk(root,0)
    h=b'\xa2eroots\x81\xd8\x2a\x58'+bytes([len(root)+1])+b'\0'+root+b'gversion\x01'
    car=frame(h)+b''.join(frame(b+v) for b,v in blocks.items())
    check(len(car)<=MAX,'car_size')
    return bytes(data),car,len(blocks)

@contextmanager
def peer(name,executable=".lab-kubo/peer"):
    script='read -r line; LAB_RSA=$(printf "%s" "$line" | base64 -d); export LAB_RSA; exec /probe stdin "$1"'
    cmd=run+['-v',str(Path(executable).resolve())+':/probe:ro',image,'-c',script,'sh',name]
    if os.getenv('RELAY_LAB_NATIVE')=='1':
        check(executable=='.lab-kubo/platform','native probe')
        cmd=['sh','-c',script.replace('/probe',executable),'sh',name]
    with subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE) as p:
        p.stdin.write(base64.b64encode(subprocess.check_output(['openssl','genrsa']+(['-traditional'] if os.getenv('RELAY_LAB_NATIVE')=='1' else [])+['2048'],stderr=subprocess.DEVNULL))+b'\n')
        p.stdin.flush()
        lock=threading.Lock()
        def fetch(c):
            with lock:
                p.stdin.write((c+'\n').encode());p.stdin.flush()
                info,sep,data=p.stdout.readline().partition(b' data=')
            if not sep:raise ValueError(info.strip().split()[-1].decode() if info else 'probe_exit')
            check(info.startswith(c.encode()+b' '),'mismatch')
            return base64.b64decode(data)
        def many(keys):
            check(1<=len(keys)<=8,'batch_size')
            for key in keys:binary(key)
            with lock:
                p.stdin.write(('batch '+' '.join(keys)+'\n').encode());p.stdin.flush()
                answer=json.loads(p.stdout.readline())
            check(answer is not None and set(answer)==set(keys),'incomplete_batch')
            return {k:base64.b64decode(v,validate=True) for k,v in answer.items()}
        def hints(keys):
            check(1<=len(keys)<=16,'hint_size')
            for k in keys:binary(k)
            with lock:
                p.stdin.write(('hints '+' '.join(keys)+'\n').encode());p.stdin.flush()
                return json.loads(p.stdout.readline())
        if executable=='.lab-kubo/hints':fetch.hints=hints
        fetch.many=many
        try:yield fetch
        finally:p.stdin.close()

def deliver(c,raw,car):
    res=subprocess.run(run+['--network','none','--tmpfs','/tmp:size=64m',image,'-c',Path('offline.sh').read_text(),'sh','recv',c],input=car,capture_output=True,timeout=12)
    check(res.returncode==0 and res.stdout==raw,'offline_mismatch')

def read_image(c,fetch):
    start=time.monotonic()
    r=dict(cid=c,start=time.time())
    try:
        raw,car,n=file_car(c,fetch)
        r.update(fetch_ms=round((time.monotonic()-start)*1000),blocks=n,size=len(raw),car=len(car))
        deliver(c,raw,car)
        r['status']='ok'
    except Exception as e:r['status']=str(e)[:50] if isinstance(e,ValueError) else type(e).__name__
    r['ms']=round((time.monotonic()-start)*1000)
    return r

if __name__=='__main__':
    with peer(sys.argv[1]) as fetch:
        for line in sys.stdin:
            print(json.dumps(read_image(line.strip(),fetch)),flush=True)
