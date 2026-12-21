"""Race a public, mint-bound page hint against the user's sequential Kubo reads."""
import concurrent.futures as cf,http.client,re,sys,threading,time,zlib
from logo_sources import main,collect
from ws_user import root

def image_hint(data,mint):
    prefix=b'https://images.pump.fun/coin-image/'+mint.encode()+b'?'
    for match in re.finditer(re.escape(prefix)+rb'[^"<>\s]{0,220}?(?:&amp;|&)ipfs=([A-Za-z0-9]{32,128})(?=[&"\s])',data):
        c=root(match[1].decode())
        if c:return c
    return ''

local=threading.local()
def probe(mint,t0,source,log,stop,reuse=False):
    row=dict(kind='page',token=mint,t0=t0,source=source,image='')
    c=getattr(local,'conn',None) if reuse else None
    row['reused']=bool(c and c.sock)
    if not c:c=http.client.HTTPSConnection('pump.fun',timeout=5)
    keep=False
    start=time.monotonic()
    try:
        c.request('GET','/coin/'+mint,headers={'User-Agent':'ipfs-accelerator-lab/1','Accept-Encoding':'gzip'})
        r=c.getresponse()
        row.update(status=r.status,headers_ms=round((time.time()-t0)*1000,1))
        if r.status in (401,403,429):stop.set()
        if r.status!=200:return
        enc=r.getheader('Content-Encoding')
        if enc not in (None,'identity','gzip'):return
        dec=zlib.decompressobj(31) if enc=='gzip' else None
        buf=b''
        n=0
        while n<2<<20 and len(buf)<3<<20 and time.monotonic()-start<6:
            b=r.read1(16384)
            if not b:break
            n+=len(b)
            pos=max(0,len(buf)-512)
            buf+=dec.decompress(b,(3<<20)-len(buf)) if dec else b
            key=image_hint(buf[pos:],mint)
            if key:
                row.update(image=key,ready=time.time())
                break
        row.update(wire=n,unpacked=len(buf))
        if reuse and row['image'] and time.monotonic()-start<5:
            rest=r.read((2<<20)-n)
            row['total_wire']=n+len(rest)
            keep=r.isclosed() and c.sock is not None
    except Exception as e:row['error']=type(e).__name__
    finally:
        if keep:local.conn=c
        else:
            local.conn=None
            c.close()
        log(**row)

async def race(seconds,log,gw,pool):
    seen=set()
    slots=threading.BoundedSemaphore(2)
    stop=threading.Event()
    last=0
    with cf.ThreadPoolExecutor(2) as clients:
        def observe(**x):
            nonlocal last
            log(**x)
            if x['kind'] not in ('ws','chain'):return
            k=x['token']
            if k in seen:return
            seen.add(k)
            if stop.is_set() or time.monotonic()-last<1 or not slots.acquire(False):
                log(kind='skip',token=k,reason='stop' if stop.is_set() else 'capacity')
                return
            last=time.monotonic()
            f=clients.submit(probe,k,x['t0'],x.get('source','chain'),log,stop,'--reuse' in sys.argv)
            f.add_done_callback(lambda _:slots.release())
        await collect(seconds,observe,gw,pool)
if __name__=='__main__':
    reuse='--reuse' in sys.argv
    main(int(sys.argv[1]),'logo-keep' if reuse else 'logo-page',race,early=reuse)
