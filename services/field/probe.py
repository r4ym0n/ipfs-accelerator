"""Bounded public raw-block sampling. No arbitrary redirects, no URL fetching, no bodies logged."""
import base64,http.client,time,json,sys,random
from pathlib import Path
import service
f=service.f
def fields(b):
    pos=0
    while pos<len(b):
        tag,pos=f.read_varint(b,pos)
        if tag&7==0:v,pos=f.read_varint(b,pos)
        elif tag&7==2:
            n,pos=f.read_varint(b,pos)
            if pos+n>len(b):raise ValueError()
            v=b[pos:pos+n];pos+=n
        else:raise ValueError()
        yield tag>>3,v
def inline(b):
    data=None
    for field,value in fields(b):
        if field==2:return None
        if field==1:data=value
    props=dict(fields(data))
    if props.get(1) not in (0,2):raise ValueError()
    return props.get(2)
def unixfs_data_prefix(b):
    try:
        pos=0
        while pos<len(b):
            tag,pos=f.read_varint(b,pos)
            field,wire=tag>>3,tag&7
            if wire==0:_,pos=f.read_varint(b,pos)
            elif wire!=2:return b''
            else:
                size,pos=f.read_varint(b,pos)
                if field==1:
                    data=b[pos:pos+size]
                    tag,data_pos=f.read_varint(data,0)
                    while data_pos<len(data):
                        data_field,data_wire=tag>>3,tag&7
                        if data_wire==0:_,data_pos=f.read_varint(data,data_pos)
                        elif data_wire==2:
                            data_size,data_pos=f.read_varint(data,data_pos)
                            if data_field==2:return data[data_pos:data_pos+data_size]
                            data_pos+=data_size
                        else:return b''
                        if data_pos>=len(data):break
                        tag,data_pos=f.read_varint(data,data_pos)
                pos+=size
    except (ValueError,IndexError,OverflowError):
        return b''
    return b''
def image_prefix_kind(b):
    if f.looks_like_image(b):return 'raw'
    try:data=inline(b)
    except (TypeError,ValueError,IndexError,OverflowError):data=None
    if data and f.looks_like_image(data):return 'pb'
    data=unixfs_data_prefix(b)
    return 'pb' if data and f.looks_like_image(data) else ''
def classify(b):
    pb=False
    if not b.lstrip().startswith(b'{') and not f.looks_like_image(b):
        try:b=inline(b)
        except (TypeError,ValueError,IndexError,OverflowError):return 'other',None
        if not b:return 'not_inline',None
        pb=True
    prefix='pb_' if pb else 'raw_'
    if f.looks_like_image(b):return prefix+'image',None
    try:o=json.loads(b)
    except (ValueError,TypeError,RecursionError):return 'other',None
    if isinstance(o,dict) and all(isinstance(o.get(k),str) and o[k].strip() for k in ('name','symbol','image')):
        c=service.root(o['image'])
        return prefix+('token_ipfs' if c else 'token_other'),c or None
    return 'other',None
def rawcid(key):
    mh=bytes.fromhex(key)
    if len(mh)!=34 or mh[:2]!=b'\x12\x20':raise ValueError()
    return 'b'+base64.b32encode(b'\x01\x55'+mh).decode().lower().rstrip('=')
def test(h,key,group,ts,images=None,metadata=None,fallback=None):
    t=time.time()
    x=dict(mh=key,group=group,t=t,age=round(t-ts,3))
    try:
        c=rawcid(key)
        h.request('GET','/ipfs/'+c+'?format=raw',headers={'Accept':'application/vnd.ipld.raw','User-Agent':'ipfs-accelerator-lab/1','Range':'bytes=0-262143' if images is not None else 'bytes=0-4095'})
        r=h.getresponse()
        x['status']=r.status
        complete_block=False
        if r.status not in (200,206):
            h.close()
            b=b''
            if r.status==404 and fallback is not None:
                try:
                    b=fallback(c) or b''
                    if b:
                        x['transport']='bitswap_fallback'
                        complete_block=True
                except Exception as e:
                    x['fallback_error']=type(e).__name__
            if not b:return x
        else:
            b=r.read(4096)
        # A single bounded GET. Only finish reading likely raw images.
        if images is not None:
            from ad_images import MAX_BLOCK, signature
            if signature(b):
                if not complete_block:
                    b += r.read(MAX_BLOCK-len(b))
                if f.verify_block(f.decode_cid(c),b):
                    images.offer(bytes.fromhex(key), b)
        x['read']=len(b)
        if not complete_block and not r.isclosed():h.close()
        if f.verify_block(f.decode_cid(c),b):
            x['verified']=True
            x['kind'],im=classify(b)
            if im:x['image']=im
            if metadata is not None and x['kind'] in ('raw_token_ipfs','pb_token_ipfs'):
                metadata.offer(x['kind'],bytes.fromhex(key),b)
        else:
            image_kind=image_prefix_kind(b)
            x['kind']=image_kind+'_image_candidate' if image_kind else 'unverified'
    except Exception as e:
        h.close()
        x['error']=type(e).__name__
    finally:x['ms']=round((time.time()-t)*1000,2)
    return x
def live(path):
    rand=random.Random(129)
    seen=set()
    start=time.time()
    with path.open() as src:
        src.seek(0,2)
        while len(seen)<80 and time.time()-start<112:
            pos=src.tell();line=src.readline()
            if not line.endswith('\n'):src.seek(pos);time.sleep(.1);continue
            r=json.loads(line)
            if r['kind']=='end':break
            if r['kind']!='page' or len(r['mh'])<80 or time.time()-r['t']>4:continue
            order=[(rand.randrange(40),'first40'),(rand.randrange(40,len(r['mh'])),'rest')]
            rand.shuffle(order)
            for i,g in order:
                k=r['mh'][i]
                if k not in seen and len(seen)<80:
                    seen.add(k)
                    yield k,g,r['t']
def run(seq):
    h=http.client.HTTPSConnection('gateway-v3.pinata.cloud',timeout=3)
    try:
        for key,g,ts in seq:
            r=test(h,key,g,ts)
            print(json.dumps(r),flush=True)
            if r.get('status') in (401,403,429):break
            time.sleep(.45)
    finally:h.close()
if __name__=='__main__':run(live(Path('ads.jsonl')))
