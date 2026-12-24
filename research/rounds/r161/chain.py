"""Sample a single file, not the caller's unknown path. Only query verified CID blocks."""
import json,time,collections,re
import fetchd as f
from directory import getblock,links,details,fields,ids
def read_one(i):
    t=time.monotonic()
    def elapsed():return round(1000*(time.monotonic()-t))
    out=dict(i=i)
    try:
        root=ids[i-1]
        b=getblock(root,i)
        out.update(root_ms=elapsed())
        for depth in range(4):
            a=list(links(b))
            typ=dict(fields(dict(fields(b))[1]))[1]
            if typ==1:break
            assert typ==5
            if any(len(n)>2 for n,k in a):
                a=[(n[2:],k) for n,k in a if len(n)>2]
                break
            b=getblock(a[0][1],i)
        else:raise ValueError('depth')
        out.update(depth=depth,listed=len(a),numeric=sum(bool(re.fullmatch('[0-9]+(?:[.]json)?',n)) for n,k in a))
        n,k=next((n,k) for n,k in a if re.fullmatch('[a-zA-Z0-9_. -]{1,150}',n))
        b=getblock(k,i)
        if f.decode_cid(k)[0]==112:
            b=dict(fields(dict(fields(b))[1]))[2]
        metadata=json.loads(b)
        ref=metadata['image']
        image,path=f.split_ipfs_ref(ref)
        out.update(meta_bytes=len(b),meta_ms=elapsed(),ipfs=bool(image),has_path=bool(path),attributes='attributes' in metadata)
        if image and not path and f.decode_cid(image) and len(image)<110:
            img=getblock(image,i)
            d=details(image,img)
            out.update(image_type=d['kind'],image_size=d['n'],image_links=d.get('links',0))
    except Exception as exc:
        out.update(error=type(exc).__name__)
        if exc.args and type(exc.args[0])==int:out['code']=exc.args[0]
    out['total_ms']=elapsed()
    print(json.dumps(out),flush=True)
    return out.get('code')
for i in [2,4,6,7,8]:
    if read_one(i) in (401,403,429):break
    time.sleep(.5)
