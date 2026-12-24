"""Investigate the R239 tail. No changes to production or shared gateway."""
import datetime, hashlib, http.client, io, json, os, socket, subprocess, sys, tempfile, time
from pathlib import Path
from collections import Counter
from PIL import Image
import ab

def readrows(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.startswith('{')]

def events():
    return [r for r in readrows('runs/r239.log') if r.get('event')=='sample' and r.get('cid')]

def analyse():
    warm=readrows('runs/r239/warmer.log')
    jobs=[(datetime.datetime.fromisoformat(w['time'].replace('Z','+00:00')).timestamp(),w) for w in warm if w.get('msg')=='bitswap_writeback']
    seen=set()
    for r in sorted(events(),key=lambda x:x['received']):
        cid=r['cid']
        t=r['received']
        match=sorted([(round((s-t)*1000),w['result']) for s,w in jobs if w['cid']==cid and 0<=s-t<=.8])
        pre=[w for w in warm if w.get('event')=='preheat' and w['token'].lower()==r['token'] and w.get('ok')]
        ready=round((datetime.datetime.fromisoformat(pre[0]['at']).timestamp()-t)*1000) if pre else None
        print(json.dumps(dict(cid=cid,phase=r['phase'],first_meta=cid not in seen,
              ms=r['ms'],meta_ms=r.get('meta_ms'),stage=r['stage'],early=match[0] if match else None,
              ready=ready,slow=r['ms']>=3000,timeout=r.get('error')=='timeout')))
        seen.add(cid)

def get(cid,deadline,metrics,limit):
    start=time.monotonic()
    def elapsed():
        return round((time.monotonic()-start)*1000,2)
    conn=http.client.HTTPConnection('127.0.0.1',30880,timeout=max(.001,deadline-start))
    try:
        conn.request('GET','/ipfs/'+cid,headers={'User-Agent':'ipfs-accelerator-tail-lab/0.4'})
        with conn.getresponse() as r:
            metrics.update(headers=elapsed(),status=r.status)
            if r.status!=200:
                raise ValueError('status')
            buf=bytearray()
            while True:
                left=deadline-time.monotonic()
                if left<=0:
                    raise TimeoutError
                if conn.sock:
                    conn.sock.settimeout(left)
                data=r.read1(65536)
                if not data:
                    break
                if not buf:
                    metrics['first']=elapsed()
                buf.extend(data)
                if len(buf)>limit:
                    raise ValueError('limit')
            metrics.update(download=elapsed(),size=len(buf))
            codec,_,digest=ab.fetchd.decode_cid(cid)
            if codec==85 and hashlib.sha256(buf).digest()!=digest:
                raise ValueError('digest')
            return buf
    finally:
        conn.close()

def replay(row):
    t=time.monotonic()
    result=dict(cid=row['cid'],original=row['stage'],meta={},image={},stage='meta')
    try:
        meta=get(row['cid'],t+10,result['meta'],1<<20)
        image=ab.root(json.loads(meta)['image'])
        if row.get('image',image)!=image:
            raise ValueError('binding')
        result.update(image_cid=image,stage='image')
        data=get(image,t+10,result['image'],16<<20)
        if row.get('image_sha') and hashlib.sha256(data).hexdigest()!=row['image_sha']:
            raise ValueError('image_mismatch')
        result['stage']='decode'
        d=time.monotonic()
        with Image.open(io.BytesIO(data),formats=['JPEG','PNG','GIF','WEBP']) as im:
            if im.width*im.height>16000000:
                raise ValueError('dimensions')
            im.load()
            result.update(stage='done',fmt=im.format,decode=round((time.monotonic()-d)*1000,2))
    except Exception as e:
        result['error']=type(e).__name__
    result['ms']=round((time.monotonic()-t)*1000,2)
    print(json.dumps(result),flush=True)

def run():
    for port in (30501,30880):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            s.bind(('127.0.0.1',port))
    with tempfile.TemporaryDirectory() as tmp,open('runs/r240/node.log','x') as out:
        p=subprocess.Popen([os.path.abspath('runs/r231/ab-kubo')],cwd=tmp,stdout=out,stderr=out)
        try:
            time.sleep(10)
            for r in events():
                if r['ms']>=3000:
                    if p.poll() is not None:
                        raise RuntimeError('Kubo exited')
                    replay(r)
        finally:
            p.terminate()
            p.wait(10)

if __name__=='__main__':
    if sys.argv[1:] == ['--replay']:
        run()
    else:
        analyse()
