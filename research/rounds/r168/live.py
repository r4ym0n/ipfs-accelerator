"""Bounded live Flap experiment. All timing is relative to receipt, in ms."""
import asyncio,base64,concurrent.futures as cf,hashlib,http.client,io,json,re,sys,threading,time
from urllib.parse import quote
import websockets
from PIL import Image,ImageOps,ImageChops,ImageStat
from preview import first_scan
PORTAL='0xe2cE6ab80874Fa9Fa2aAE65D277Dd6B8e65C9De0'
TOPIC='0x504e7f360b2e5fe33cbaaae4c593bc55305328341bf79009e43e0e3b7f699603'
FLAP='flap.mypinata.cloud'
FILE='ipfs.filebase.io'
blocked=set()
lock=threading.Lock()

def log(row):
    with lock:print(json.dumps(row),flush=True)

def cid(ref):
    if not isinstance(ref,str):return ''
    m=re.fullmatch(r'(?:(?:ipfs://|https://[^/]+/ipfs/))?(baf(?:krei|ybei)[a-z2-7]{52,54}|Qm[1-9A-HJ-NP-Za-km-z]{44})',ref)
    return m[1] if m else ''

def valid(c,b):
    if not c.startswith('bafkrei'):return None
    return base64.b32encode(b'\x01\x55\x12\x20'+hashlib.sha256(b).digest()).decode().lower().rstrip('=')==c[1:]

def smallpath(c):
    return '/_next/image?url='+quote('https://'+FLAP+'/ipfs/'+c,safe='')+'&w=64&q=75'

def pixels(b):
    with Image.open(io.BytesIO(b),formats=['PNG','JPEG','WEBP','GIF']) as im:
        if im.width*im.height>16000000:raise ValueError()
        im.load()
        rgb=ImageOps.exif_transpose(im).convert('RGBA')
        return rgb.resize((64,64),Image.Resampling.LANCZOS),im.format,im.width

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
        if r.status in (401,403,429):blocked.add(host)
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

def measure(t,token,meta):
    out=dict(token=token,meta=meta)
    try:
        with cf.ThreadPoolExecutor(4) as pool:
            jobs=[pool.submit(fetch,t,h,'/ipfs/'+meta,'meta',meta) for h in (FLAP,FILE)]
            out['sources']=[]
            image=None
            for fut in cf.as_completed(jobs):
                m,c,_=fut.result()
                out['sources'].append(m)
                if c and not image:
                    image=c
                    out.update(image=c,metadata_ms=m['done'])
                    small=pool.submit(fetch,t,'flap.sh',smallpath(c),'small',c)
                    full=pool.submit(fetch,t,FILE,'/ipfs/'+c,'full',c)
            if not image:return
            out['full'],ref,early=full.result()
            out['small'],thumb,_=small.result()
            if ref and early:
                out['early_mae']=round(sum(ImageStat.Stat(ImageChops.difference(ref.convert('RGB'),early)).mean)/3,2)
            if ref and thumb:
                out['mae']=round(sum(ImageStat.Stat(ImageChops.difference(ref,thumb)).mean)/4,2)
            if thumb:
                time.sleep(.3)
                out['repeat'],_,_=fetch(time.monotonic(),'flap.sh',smallpath(image),'small',image)
    except Exception as e:out['error']=type(e).__name__
    finally:log(out)

async def run(sec,cap,pool,callback=measure):
    async with websockets.connect('wss://bsc-rpc.publicnode.com',open_timeout=10,max_size=2<<20) as ws:
        async def rpc(i,method,params):
            await ws.send(json.dumps(dict(jsonrpc='2.0',id=i,method=method,params=params)))
            msg=json.loads(await asyncio.wait_for(ws.recv(),10))
            if msg.get('id')!=i or not msg.get('result'):raise ValueError('RPC')
            return msg['result']
        if int(await rpc(1,'eth_chainId',[]),16)!=56:raise ValueError('chain')
        sub=await rpc(2,'eth_subscribe',['logs',dict(address=PORTAL,topics=[TOPIC])])
        seen=set()
        end=time.monotonic()+sec
        log(dict(start=time.time()))
        while len(seen)<cap and time.monotonic()<end:
            try:raw=await asyncio.wait_for(ws.recv(),end-time.monotonic())
            except asyncio.TimeoutError:break
            t=time.monotonic()
            p=json.loads(raw).get('params',{})
            if p.get('subscription')!=sub:continue
            ev=p['result']
            if ev.get('removed') or ev['address'].lower()!=PORTAL.lower() or ev['topics'][0]!=TOPIC:continue
            d=bytes.fromhex(ev['data'][2:])
            if len(d)<224:continue
            token='0x'+d[108:128].hex()
            if token in seen:continue
            seen.add(token)
            pos=int.from_bytes(d[192:224],'big')
            size=int.from_bytes(d[pos:pos+32],'big')
            meta=cid(d[pos+32:pos+32+size].decode(errors='replace').strip()) if size<=512 else ''
            log(dict(event=token,at=time.time(),root=meta))
            if meta:pool.submit(callback,t,token,meta)
        log(dict(end=time.time()))
if __name__=='__main__':
    with cf.ThreadPoolExecutor(4) as pool:
        asyncio.run(run(int(sys.argv[1]),int(sys.argv[2]),pool))
