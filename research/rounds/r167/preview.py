"""Opt-in lab preview. Only use with verified prefix blocks, never serve as an original."""
import io
from PIL import Image

def first_scan(data):
    if not data.startswith(b'\xff\xd8'):
        return None
    p=2
    progressive=False
    while p+4<=len(data) and data[p]==255:
        marker=data[p+1]
        size=int.from_bytes(data[p+2:p+4],'big')
        if size<2 or p+2+size>len(data):
            return None
        if marker==194:
            progressive=True
        if marker==218:
            if not progressive or size<8 or data[p+2+size-3]!=0:
                return None
            k=p+2+size
            while k<len(data)-1:
                k=data.find(b'\xff',k)
                if k<0 or k+1>=len(data):return None
                m=data[k+1]
                if m==0 or 208<=m<=215:
                    k+=2
                    continue
                if m not in (196,218,217):return None
                with Image.open(io.BytesIO(data[:k]+b'\xff\xd9'),formats=('JPEG',)) as im:
                    if im.width*im.height>16000000 or not im.info.get('progressive'):
                        return None
                    im.load()
                    return im.convert('RGB')
        p+=size+2
    return None
