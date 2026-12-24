import hashlib,http.client,time,json
from service import f as fetchd,root
flags={}
def user(arm,gw,event,log,detail=False):
    t0=event['t0']
    r=dict(arm=arm,token=event['token'],t0=t0,meta=event['meta'],ok=False)
    def elapsed():return round((time.time()-t0)*1000,3)
    def get(role,c,limit):
        r['step']=role
        r[role+'_start']=elapsed()
        left=10-(time.time()-t0)
        if left<=0:raise TimeoutError()
        conn=http.client.HTTPConnection(gw.removeprefix('http://'),timeout=left)
        try:
            conn.request('GET','/ipfs/'+c)
            res=conn.getresponse()
            if detail:r[role+'_headers']=elapsed()
            r[role+'_hot']=res.getheader('X-Lab-Root-Hot')
            r[role+'_status']=res.status
            r[role+'_flight']=res.getheader('X-Lab-Flight')
            for field in ('age','written'):
                r[role+'_'+field]=int(res.getheader('X-Lab-'+field) or 0)
            if res.status!=200:raise ValueError('http')
            expected=res.length
            if detail:
                first=res.read(1)
                r[role+'_first']=elapsed()
                data=first+res.read(limit)
                if role=='logo':
                    r['format']=next((n for sig,n in ((b'\x89PNG','png'),(b'\xff\xd8','jpeg'),(b'GIF8','gif'),(b'RIFF','webp'),(b'BM','bmp')) if data.startswith(sig)),'other')
                    if r['format']=='png' and len(data)>=24:r['pixels']=[int.from_bytes(data[j:j+4],'big') for j in (16,20)]
            else:data=res.read(limit+1)
            if len(data)>limit or not data or expected not in (None,len(data)):raise ValueError('size')
            r[role+'_end']=elapsed()
            if arm=='assist' and role=='metadata':flags[event['token']]=True
            r[role+'_sha']=hashlib.sha256(data).hexdigest()
            r[role+'_bytes']=len(data)
            if r[role+'_end']>10000:raise TimeoutError()
            return data
        finally:conn.close()
    try:
        if not r['meta']:raise ValueError('unsupported_meta')
        data=get('metadata',r['meta'],1<<20)
        r['step']='parse'
        obj=json.loads(data)
        ref=obj.get('image') if isinstance(obj,dict) else None
        c=root(ref)
        if not c:raise ValueError('unsupported_image' if ref else 'no_image')
        r['image']=c
        data=get('logo',c,5<<20)
        if not fetchd.looks_like_image(data):raise ValueError('not_image')
        r['ok']=True
    except Exception as e:
        r['error']=str(e) if type(e)==ValueError and str(e) in ('http','size','unsupported_meta','unsupported_image','no_image','not_image') else type(e).__name__
    finally:
        r['total']=elapsed()
        log(kind='user',**r)

