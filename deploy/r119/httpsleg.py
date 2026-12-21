"""Only explicit public HTTPS destinations. No HTTP response cache or redirects."""
import hashlib,http.client,ipaddress,json,re,socket,threading,time,urllib.parse
import service
from race import fetch
META={'pub-7f44ca74ee814c7e8b057d3c8cf44474.r2.dev','meta.uxento.io','j7m.io','meta.thecompanysol.fun','storage.googleapis.com'}
IMAGE=META|{'pbs.twimg.com','axiom-sol-v2.sfo3.cdn.digitaloceanspaces.com'}
MORE={'m.rapidlaunch.io','metadata.levitatingbananatree.xyz','fast-ipfs.com','api.vortexdeployer.com','meta.sdfgsdfsdf.uk'}
MORE_IMAGE=MORE|{'static.datapi.jup.ag','edge.uxento.io'}
lock=threading.Lock()
idle={}
blocked=set()
class TLS(http.client.HTTPSConnection):
    def connect(self):
        for _,_,_,_,addr in socket.getaddrinfo(self.host,443,socket.AF_INET,socket.SOCK_STREAM):
            ip=ipaddress.ip_address(addr[0])
            if not ip.is_global or ip.is_multicast:continue
            with socket.create_connection(addr,timeout=self.timeout) as raw:
                self.sock=self._context.wrap_socket(raw,server_hostname=self.host)
            return
        raise ValueError('address')
def reset():
    with lock:
        for c in idle.values():c.close()
        idle.clear()
def target(ref,hosts):
    if isinstance(ref,str) and 'pbs.twimg.com' in hosts and re.fullmatch(r'https://pbs[.]twimg[.]com/media/[A-Za-z0-9_-]{1,100}(?:[.](?:jpg|png|webp))?[?](?:format=(?:jpg|png|webp)&name=(?:small|medium|large|orig|[0-9]{1,4}x[0-9]{1,4})|name=(?:small|medium|large|orig|[0-9]{1,4}x[0-9]{1,4})&format=(?:jpg|png|webp))',ref):
        return urllib.parse.urlsplit(ref)
    if not isinstance(ref,str) or not re.fullmatch(r'https://[a-z0-9.-]+/[A-Za-z0-9_./-]{1,1024}',ref):raise ValueError('url')
    u=urllib.parse.urlsplit(ref)
    if u.netloc not in hosts or '//' in u.path or set(u.path.split('/'))&{'.','..'}:raise ValueError('host')
    return u
def get(u,limit,reuse,end):
    with lock:
        if u.hostname in blocked:raise ValueError('blocked')
        c=idle.pop((threading.current_thread().name.split('_')[0],u.hostname),None) if reuse else None
    for attempt in range(2):
        left=min(4,end-time.time())
        if left<=0:raise TimeoutError()
        recycled=c is not None
        if not recycled:c=TLS(u.hostname,timeout=left)
        try:
            if c.sock:c.sock.settimeout(left)
            c.request('GET',u.path+('?' + u.query if u.query else ''),headers={'User-Agent':'ipfs-accelerator-lab/1'})
            res=c.getresponse()
            if res.status in (401,403,429):
                with lock:blocked.add(u.hostname)
            if res.status!=200:raise ValueError(str(res.status))
            n=res.length
            data=res.read(limit+1)
            if not data or len(data)>limit or n not in (None,len(data)):raise ValueError('length')
            if reuse and c.sock:
                with lock:
                    if (threading.current_thread().name.split('_')[0],u.hostname) not in idle:idle[(threading.current_thread().name.split('_')[0],u.hostname)]=c;c=None
            return data
        except (ConnectionError,http.client.RemoteDisconnected):
            if not recycled or attempt:raise
        finally:
            if c:c.close()
            c=None
def read(a,gw,r,log):
    t=r['t0']
    x=dict(kind='user',arm=a,t0=t,meta='',token=r['token'],ok=False,step='meta')
    def elapsed():return (time.time()-t)*1000
    try:
        h=urllib.parse.urlsplit(r['ref']).hostname or ''
        if re.fullmatch('[a-z0-9.-]{1,100}',h):x['host']=h
        u=target(r['ref'],META|MORE)
        x['host']=u.hostname
        try:b=get(u,1<<20,True,t+10)
        except ValueError as err:
            if str(err)!='404' or u.hostname!='j7m.io' or elapsed()>1500:raise
            x['retry404']=True
            time.sleep(.25)
            b=get(u,1<<20,True,t+10)
        im=json.loads(b)['image']
        x.update(metadata_sha=hashlib.sha256(b).hexdigest(),metadata_bytes=len(b),metadata_end=elapsed(),step='logo',logo_start=elapsed())
        cid=service.root(im)
        if cid:
            x['image']=cid
            _,sha,n,_=fetch(gw['base' if a=='base' else 'pool'],cid,False,t+10)
        else:
            h=urllib.parse.urlsplit(im).hostname or ''
            if re.fullmatch('[a-z0-9.-]{1,100}',h):x['img_host']=h
            u=target(im,IMAGE|MORE_IMAGE)
            data=get(u,5<<20,True,t+10)
            if not service.f.looks_like_image(data):raise ValueError('format')
            sha,n=hashlib.sha256(data).hexdigest(),len(data)
            x['image']='https-sha256-'+hashlib.sha256(im.encode()).hexdigest()
        x.update(logo_bytes=n,logo_sha=sha,logo_end=elapsed())
        x['ok']=x['logo_end']<=10000
    except Exception as e:
        x['error']=str(e) if type(e)==ValueError and str(e) in ('url','host','length','format','blocked','301','302','403','404','429','401') else type(e).__name__
    finally:log(**x)
