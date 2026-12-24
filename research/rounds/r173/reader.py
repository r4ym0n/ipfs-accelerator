import http.client,time,hashlib,json
from live import blocked,valid,cid,pixels,FILE
from dag import validate
from preview import first_scan
from PIL import Image

def stop_source(host,status,stage):
    if status in (401,403,429):
        blocked.add(host)
        # One structured record per refusal, including late losing branches.
        print(json.dumps(dict(kind='source_stop',ts=time.time(),host=host,
                              status=status,stage=stage)),flush=True)

def verify_dag(c,b):
    if FILE in blocked:return False
    conn=http.client.HTTPSConnection(FILE,timeout=6)
    try:
        conn.request("GET","/ipfs/"+c+"?format=raw",headers={"Accept":"application/vnd.ipld.raw","User-Agent":"ipfs-accelerator-lab/0.2"})
        r=conn.getresponse()
        stop_source(FILE,r.status,'root')
        root=r.read(131073)
        return r.status==200 and len(root)<=131072 and validate(c,root,b)
    finally:conn.close()

def fetch(t,host,path,mode,c,acquire=None,release=None):
    def ms():return round((time.monotonic()-t)*1000,2)
    row={'host':host,'start':ms()}
    if host in blocked:return dict(error='blocked'),None,None
    conn=acquire(host) if acquire else http.client.HTTPSConnection(host,timeout=6)
    row['reuse']=conn.sock is not None
    clean=False
    preview=None
    try:
        headers={'User-Agent':'ipfs-accelerator-lab/0.2','Accept-Encoding':'identity'}
        if mode=='small':headers['Accept']='image/webp'
        conn.request('GET',path,headers=headers)
        r=conn.getresponse()
        row.update(status=r.status,hdr=ms())
        stop_source(host,r.status,mode)
        if r.status!=200:return row,None,None
        limit=(8<<20) if mode=='full' else 262144
        b=r.read(65536)
        if mode=='full' and len(b)==65536 and b.startswith(b'\xff\xd8'):
            try:
                im=first_scan(b)
                if im is not None:
                    preview=im.resize((64,64),Image.Resampling.LANCZOS)
                    row['preview']=ms()
            except Exception:pass
        b+=r.read(limit+1-len(b))
        if not b or len(b)>limit or r.length:raise ValueError()
        clean=True
        row.update(n=len(b),read=ms(),sha=hashlib.sha256(b).hexdigest())
        if mode!='small':
            row['verified']=valid(c,b)
            if c.startswith('bafybei'):row['verified']=verify_dag(c,b)
            if row['verified'] is False:raise ValueError()
        if mode=='meta':
            value=cid(json.loads(b).get('image'))
            if not value:raise ValueError()
        else:
            value,fmt,width=pixels(b)
            row.update(fmt=fmt,w=width)
        row['done']=ms()
        return row,value,preview
    except Exception as exc:
        row['error']=type(exc).__name__
        return row,None,None
    finally:
        if clean and release:release(host,conn)
        else:conn.close()
