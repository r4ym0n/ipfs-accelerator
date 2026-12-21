"""Bounded requests to fixed public endpoints. No forwarding or redirects."""
import time, json, hashlib, http.client, io
from urllib.parse import quote
from pathlib import Path
from PIL import Image
CASES=[["bafybeieg2mvocdgzpvyd2cba65dfqds4dpmbu3d3b6eugrwvuerczfg6p4","cf5decd9ce02aad6553e75defde45ab2fdd635170621d98877add50a62458c65"],["bafybeifohbylfou6fyvmu6nl25i35kcj3rysfq7qegt2mlpqflbwj44y4u","b8f5c0a587ca2778a3f21e16f9003283bbb2a2cc4870d3a38db3fbaedf718329"],["bafybeidso3kexyr2m5snuh45bvudfctyqxjm4gjpehw7eqqrwykui5cjxq","dca6f5d9b27072c8f12c2f39fb7ebfafffecb1b19778d791d954a09daed86a6f"],["bafkreibz2a5ipib2giwsitoqe7jgunmdppsqik67jlj3jvisjni6c5shme","39d03a87a03a322d244dd027d26a35837be5042bdf4ad3b4d5124b51e1764761"]]
def get(host,path,limit,headers=None):
    start=time.monotonic()
    info={}
    data=b''
    h=http.client.HTTPSConnection(host,timeout=12)
    try:
        h.request('GET',path,headers={'User-Agent':'ipfs-accelerator-lab/0.2','Accept-Encoding':'identity',**(headers or {})})
        r=h.getresponse()
        info.update(status=r.status,hdr=round(1000*(time.monotonic()-start)),ranged=r.status==206)
        if r.status in (200,206):
            data=r.read(limit+1)
            if len(data)>limit or r.length:
                raise ValueError('size')
            info.update(n=len(data),sha=hashlib.sha256(data).hexdigest())
    except Exception as exc:
        info['error']=type(exc).__name__
        data=b''
    finally:
        h.close()
    info['ms']=round(1000*(time.monotonic()-start))
    return info,data

def run():
    stopped=set()
    for i,(cid,sha) in enumerate(CASES,1):
        src='https://flap.mypinata.cloud/ipfs/'+cid
        for mode,host,path,limit,headers in [
            ('small','flap.sh','/_next/image?url='+quote(src,safe='')+'&w=64&q=75',262144,{'Accept':'image/webp'}),
            ('prefix','gateway.pinata.cloud','/ipfs/'+cid,65536,{'Range':'bytes=0-65535'}),
            ('full','ipfs.filebase.io','/ipfs/'+cid,8<<20,{})]:
            if host in stopped:continue
            result,b=get(host,path,limit,headers)
            if result.get('status') in (401,403,429):stopped.add(host)
            if b and mode=='full' and result.get('sha')!=sha:
                b=b''
                result['error']='digest'
            if b and mode!='prefix':
                try:
                    with Image.open(io.BytesIO(b)) as img:
                        if img.width*img.height>16000000:raise ValueError('pixels')
                        img.load()
                        result.update(fmt=img.format,w=img.width,h=img.height)
                except Exception as exc:
                    result['error']=type(exc).__name__
                    b=b''
            if b:Path('runs/r166/%d.%s'%(i,mode)).write_bytes(b)
            print(json.dumps(dict(i=i,mode=mode,**result)),flush=True)
            time.sleep(.25)
if __name__=='__main__':run()
