"""Verify flat UnixFS files with raw SHA256 leaves against a DAG-PB root."""
import base64,hashlib,http.client

def fields(b):
    pos=0
    def var():
        nonlocal pos
        n=0
        for shift in range(0,64,7):
            x=b[pos]
            pos+=1
            n|=(x&127)<<shift
            if x<128:return n
        raise ValueError()
    while pos<len(b):
        tag=var()
        x=var()
        if tag&7==2:
            pos+=x
            if pos>len(b):raise ValueError()
            x=b[pos-x:pos]
        elif tag&7:raise ValueError()
        yield tag>>3,x

def digest(b):return hashlib.sha256(b).digest()

def validate(cid,root,body):
    expected='b'+base64.b32encode(b'\x01\x70\x12\x20'+digest(root)).decode().lower().strip('=')
    if cid!=expected:return False
    items=list(fields(root))
    props=list(fields(dict(items)[1]))
    fs=dict(props)
    if fs[1]!=2 or fs[3]!=len(body):return False
    sizes=[x for k,x in props if k==4]
    ids=[dict(fields(x))[1] for k,x in items if k==2]
    if len(sizes)!=len(ids) or len(ids)>64:return False
    if not body.startswith(fs.get(2,b'')):return False
    pos=len(fs.get(2,b''))
    for n,link in zip(sizes,ids):
        if link!=b'\x01\x55\x12\x20'+digest(body[pos:pos+n]):return False
        pos+=n
    return pos==len(body)
