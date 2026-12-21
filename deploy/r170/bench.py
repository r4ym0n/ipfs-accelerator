import io,sys,time,hashlib,statistics,json,resource
from pathlib import Path
from PIL import Image,ImageOps,ImageStat,ImageChops
from probe166 import CASES
from thumbnail import Cache
try:
    import pyvips as v
    v.cache_set_max(0)
except (ImportError,OSError):
    v=None

def fast(b):
    with Image.open(io.BytesIO(b)) as im:
        im.draft("RGB",(192,192))
        im.load()
        step=max(1,im.width//256)
        img=ImageOps.exif_transpose(im.reduce(step)).convert('RGBA')
        for w in (64,128):
            buf=io.BytesIO()
            img.resize((w,round(w*img.height/img.width)),Image.Resampling.LANCZOS).save(buf,'WEBP',quality=75,method=2)
            yield buf.getvalue()
def vips(b):
    im=v.Image.thumbnail_buffer(b,128).copy_memory()
    for w in (64,128):
        yield im.resize(w/im.width).write_to_buffer('.webp',Q=75,effort=2)
def base(b):
    c=Cache()
    c.warm(b,sha)
    for w in (64,128):yield c.get(sha,w)
for i,(_,sha) in enumerate(CASES,1):
    b=Path('runs/r166/%d.full'%i).read_bytes()
    assert hashlib.sha256(b).hexdigest()==sha
    with Image.open(io.BytesIO(b)) as im:ref=im.convert('RGBA').resize((64,64),Image.Resampling.LANCZOS)
    for fn in ([base,fast,vips] if v else [base,fast]):
        times=[]
        for j in range(6):
            t=time.perf_counter()
            if fn!=base:assert hashlib.sha256(b).hexdigest()==sha
            items=list(fn(b))
            times.append(round(1000*(time.perf_counter()-t),2))
        img=Image.open(io.BytesIO(items[0])).convert('RGBA').resize((64,64),Image.Resampling.LANCZOS)
        print(json.dumps(dict(i=i,fn=fn.__name__,ms=statistics.median(times[1:]),bytes=len(items[0]),mae=round(statistics.mean(ImageStat.Stat(ImageChops.difference(img,ref)).mean),2))),flush=True)
