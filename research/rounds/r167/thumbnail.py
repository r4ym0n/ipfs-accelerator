"""Static, bounded thumbnail prototype for content with a verified file digest."""
import hashlib, io, threading
from collections import OrderedDict
from PIL import Image,ImageOps

class Cache:
    def __init__(self):
        self._lock=threading.Lock()
        self._data=OrderedDict()
        self.jobs=0

    def get(self,sha,width):
        with self._lock:
            return self._data.get((sha,width))

    def warm(self,blob,sha):
        if len(blob)>8<<20 or hashlib.sha256(blob).hexdigest()!=sha:
            raise ValueError("digest or byte limit")
        with self._lock:
            if all((sha,w) in self._data for w in (64,128)):
                return
            with Image.open(io.BytesIO(blob),formats=("PNG","JPEG","WEBP")) as im:
                if im.width*im.height>16000000 or getattr(im,"is_animated",False):
                    raise ValueError("unsupported")
                im.load()
                src=ImageOps.exif_transpose(im).convert("RGBA")
                pending={}
                for w in (64,128):
                    thumb=src.copy()
                    thumb.thumbnail((w,2*w),Image.Resampling.LANCZOS)
                    buf=io.BytesIO()
                    thumb.save(buf,"WEBP",quality=75,method=3)
                    pending[(sha,w)]=buf.getvalue()
                self._data.update(pending)
                self.jobs+=1
                while len(self._data)>128:
                    self._data.popitem(last=False)
