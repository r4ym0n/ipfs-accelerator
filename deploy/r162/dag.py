import io,json,hashlib,time,concurrent.futures as cf
from PIL import Image
from resolve import addresses, fetch
from directory import getblock,fields,links
import fetchd as f

rows={r['address']:r for r in map(json.loads,open('runs/r162/ids.jsonl'))}
def inspect(b):
    with Image.open(io.BytesIO(b)) as im:
        if im.width*im.height>40000000: raise ValueError('pixels')
        t=time.monotonic()
        im.load()
        return dict(fmt=im.format,w=im.width,h=im.height,n=len(b),sha=hashlib.sha256(b).hexdigest(),decode=round((time.monotonic()-t)*1000,1))

def check(i):
    row=rows[addresses[i-1]]
    out=dict(i=i)
    t=time.monotonic()
    try:
        def elapsed():return round((time.monotonic()-t)*1000)
        if i==6:
            b=fetch('https://static.four.meme/market/1220THhColTWzA.jpg',limit=16<<20)
        else:
            c=row['image']
            out['meta_ok']=f.verify_block(f.decode_cid(row['meta']),fetch('https://flap.mypinata.cloud/ipfs/'+row['meta']))
            t=time.monotonic()
            b=getblock(c,i)
            out.update(root_ms=elapsed(),root_bytes=len(b),codec=f.decode_cid(c)[0])
            if out['codec']==112:
                p=dict(fields(dict(fields(b))[1]))
                children=[k for _,k in links(b)]
                out.update(unixfs=p[1],size=p[3],links=len(children))
                if p[1]!=2 or len(children)>64 or p[3]>16<<20 or any(f.decode_cid(k)[0]!=85 for k in children):
                    raise ValueError('layout')
                with cf.ThreadPoolExecutor(3) as pool:
                    b=p.get(2,b'')+b''.join(pool.map(lambda k:getblock(k,i),children))
                if len(b)!=p[3]:raise ValueError('length')
        out.update(ms=elapsed(),**inspect(b))
    except Exception as exc:
        out.update(error=type(exc).__name__,code=getattr(exc,'code',exc.args[0] if exc.args and isinstance(exc.args[0],int) else None))
    print(json.dumps(out),flush=True)
    return out.get('code')
if __name__=='__main__':
    for i in (4,1,3,2,6):
        if check(i) in (401,403,429):break
