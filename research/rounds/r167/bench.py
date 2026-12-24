import sys,io,time,statistics,json,zlib,resource
from pathlib import Path
from PIL import Image,ImageChops,ImageStat
from thumbnail import Cache
sys.path.insert(0,'research/rounds/r166')
from probe166 import CASES

def rows(b):
    # Non-interlaced PNG scanlines. Bound decompression even for partial IDAT.
    if b[28]!=0:return None
    w=int.from_bytes(b[16:20],'big')
    channels={0:1,2:3,3:1,4:2,6:4}[b[25]]
    line=1+(w*b[24]*channels+7)//8
    pos=8
    d=zlib.decompressobj()
    n=0
    while pos+8<=len(b):
        size=int.from_bytes(b[pos:pos+4],'big')
        if b[pos+4:pos+8]==b'IDAT':
            n+=len(d.decompress(b[pos+8:pos+8+size],(64<<20)-n))
        pos+=size+12
    return n//line

def strict(b):
    try:
        with Image.open(io.BytesIO(b)) as im:im.load()
        return True
    except (OSError,ValueError,SyntaxError):return False

def compare(i,sha):
    def read(s):return Path('runs/r166/%d.%s'%(i,s)).read_bytes()
    b=read('full')
    prefix=read('prefix')
    small=read('small')
    if not b.startswith(prefix):raise ValueError("range mismatch")
    result={'i':i,'prefix_decodes':strict(prefix)}
    with Image.open(io.BytesIO(b)) as im:
        result['height']=im.height
        cuts=sorted(set(n for n in (65536,262144,524288,len(b)//2,len(b)*9//10) if n<len(b)))
        result['partial_ok']=[n for n in cuts if strict(b[:n])]
        if im.format=='PNG':
            result.update(interlace=b[28],rows={n:rows(b[:n]) for n in cuts})
        else:result.update(progressive=bool(im.info.get("progressive")))
        ref=im.convert('RGBA')
    target=Image.open(io.BytesIO(small)).convert('RGBA')
    ref=ref.resize(target.size,Image.Resampling.LANCZOS)
    if result.get('progressive'):
        # End JPEG only at a scan boundary. Preview only, never a verified file.
        import re
        scans=[]
        for pos in re.finditer(b'\xff(?:\xc4|\xd9)',b):
            if b'\xff\xda' not in b[:pos.start()]:continue
            preview=b[:pos.start()]+b'\xff\xd9'
            if strict(preview):
                px=Image.open(io.BytesIO(preview)).convert("RGB").resize(target.size,Image.Resampling.LANCZOS)
                diff=ImageChops.difference(px,ref.convert('RGB'))
                scans.append((pos.start(),round(statistics.mean(ImageStat.Stat(diff).mean),2)))
        result['scans']=scans
    result['mae']=round(statistics.mean(ImageStat.Stat(ImageChops.difference(ref,target)).mean),2)
    samples=[]
    for _ in range(5):
        cache=Cache()
        t=time.perf_counter()
        cache.warm(b,sha)
        samples.append(round(1000*(time.perf_counter()-t),2))
    result.update(warm_ms=statistics.median(samples),webp=[len(cache.get(sha,w)) for w in (64,128)])
    for w in (64,128):
        if not strict(cache.get(sha,w)):raise ValueError('decode')
    result['rss_kib']=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(json.dumps(result),flush=True)
if __name__=='__main__':
    for i,(_,sha) in enumerate(CASES,1):compare(i,sha)
