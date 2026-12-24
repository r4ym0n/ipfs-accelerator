"""Loopback-only replay of previously verified files. No upstream URL parameter."""
import hashlib, io, sys, time, re, json, statistics, threading, http.client
from http.server import BaseHTTPRequestHandler,HTTPServer
from pathlib import Path
from PIL import Image,ImageStat,ImageChops
from thumbnail import Cache
from preview import first_scan
sys.path.insert(0,"research/rounds/r166")
from probe166 import CASES

def handler(cache):
    known=dict(CASES)
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_GET(self):
            m=re.fullmatch(r'/logo/([a-z2-7]+)\?size=(64|128)',self.path)
            body=cache.get(known[m[1]],int(m[2])) if m and m[1] in known else None
            if not body:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Type','image/webp')
            self.send_header('Content-Length',str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    return Handler

def replay():
    cache=Cache()
    for i,(cid,sha) in enumerate(CASES,1):
        b=Path('runs/r166/%d.full'%i).read_bytes()
        prefix=Path('runs/r166/%d.prefix'%i).read_bytes()
        if hashlib.sha256(b).hexdigest()!=sha or not b.startswith(prefix):raise ValueError('prefix')
        cache.warm(b,sha)
        cache.warm(b,sha)
        t=time.perf_counter()
        px=first_scan(prefix)
        if px is not None:
            px=px.resize((64,64),Image.Resampling.LANCZOS)
            ms=round((time.perf_counter()-t)*1000,2)
            ref=Image.open(io.BytesIO(b)).convert('RGB').resize((64,64),Image.Resampling.LANCZOS)
            mae=statistics.mean(ImageStat.Stat(ImageChops.difference(px,ref)).mean)
            print(json.dumps(dict(i=i,early_ms=ms,mae=round(mae,3))))
            assert i==3 and mae<3
        else:assert i!=3
    assert cache.jobs==4
    try:cache.warm(b'bad',sha)
    except ValueError:pass
    else:raise AssertionError("digest")
    with HTTPServer(('127.0.0.1',0),handler(cache)) as server:
        thread=threading.Thread(target=server.serve_forever,daemon=True)
        thread.start()
        try:
            times=[]
            for _ in range(5):
                for cid,sha in CASES:
                    for w in (64,128):
                        start=time.perf_counter()
                        h=http.client.HTTPConnection(*server.server_address,timeout=3)
                        h.request("GET",f"/logo/{cid}?size={w}")
                        r=h.getresponse()
                        data=r.read()
                        times.append((time.perf_counter()-start)*1000)
                        assert r.status==200 and data==cache.get(sha,w)
                        with Image.open(io.BytesIO(data)) as img:img.load()
                        h.close()
            print(json.dumps(dict(n=len(times),p50=round(statistics.median(times),3),p95=round(sorted(times)[37],3))))
        finally:
            server.shutdown()
            thread.join()
if __name__=='__main__':replay()
