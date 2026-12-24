"""R179 delayed single-block fallback. Record both outcomes, never replace a verified file."""
import concurrent.futures as cf
import hashlib,http.client,json,socket,subprocess,sys,tempfile,time,threading
from pathlib import Path
from dag import fields
from live import valid,pixels,cid
stop=threading.Event()
limit=threading.BoundedSemaphore(2)
def get(i,c,arm,t):
    x={'i':i,'arm':arm}
    if arm=='F':
        if not limit.acquire(blocking=False):return dict(x,skip='busy')
        if stop.is_set():
            limit.release()
            return dict(x,skip='blocked')
        h=http.client.HTTPSConnection('ipfs.filebase.io',timeout=3)
    else:h=http.client.HTTPConnection('127.0.0.1',18080,timeout=8)
    try:
        h.request('GET','/ipfs/'+c+('?format=raw' if arm=='F' else ''),headers={'Accept':'application/vnd.ipld.raw' if arm=='F' else '*/*','User-Agent':'ipfs-accelerator-lab/0.2'})
        r=h.getresponse()
        x['status']=r.status
        if arm=='F' and r.status in (401,403,429):stop.set()
        if r.status==200:
            b=r.read((4<<20)+1)
            if not 0<len(b)<=4<<20 or r.length not in (0,None):raise ValueError()
            if arm=='F':
                if c.startswith('Qm'):
                    v=0
                    for ch in c:v=v*58+'123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'.index(ch)
                    if v.to_bytes(34,'big')!=b'\x12\x20'+hashlib.sha256(b).digest():raise ValueError()
                    node=list(fields(b))
                    if len(node)!=1 or node[0][0]!=1:raise ValueError()
                    f=dict(fields(node[0][1]))
                    b=f[2]
                    if f[1]!=2 or f[3]!=len(b):raise ValueError()
                elif not valid(c,b):raise ValueError()
            if hashlib.sha256(b).hexdigest()!=refs[i]:raise ValueError()
            if arm=='F':pixels(b)
            x['ok']=True
    except Exception as e:x['error']=type(e).__name__
    finally:
        h.close()
        if arm=='F':limit.release()
    x['ms']=round(1000*(time.monotonic()-t),1)
    return x

def test(i,c):
    assert cid(c)==c
    t=time.monotonic()
    with cf.ThreadPoolExecutor(2) as p:
        g=p.submit(get,i,c,'B',t)
        f=None
        if not c.startswith('bafy'):
            done,_=cf.wait([g],timeout=1.5)
            if not done or not g.result().get('ok'):f=p.submit(get,i,c,'F',t)
        print(json.dumps([g.result(),f.result() if f else None]),flush=True)

def main(root,rows):
    for p in (29501,29502,29880,29881,18080):
        with socket.socket() as s:s.bind(('127.0.0.1',p))
    d=Path(tempfile.mkdtemp(dir=Path('runs/r179').resolve()))
    procs=[]
    try:
        for name,cmd in [('B',['seeded']),('engine',['acceleratord','-socket',str(d/'engine.sock'),'-kubo','http://127.0.0.1:29501','-gateway','http://127.0.0.1:29880','-gateway-port','18080'])]:
            wd=d/name
            wd.mkdir()
            with open(d/(name+'.log'),'w') as f:
                procs.append(subprocess.Popen([str(root/cmd[0])]+cmd[1:],cwd=wd,stdout=f,stderr=f))
        time.sleep(12)
        assert all(p.poll() is None for p in procs)
        with cf.ThreadPoolExecutor(8) as pool:
            for idx in range(0,len(rows),4):
                jobs=[pool.submit(test,i+1,rows[i]) for i in range(idx,min(idx+4,len(rows)))]
                for j in jobs:j.result()
    finally:
        for p in procs:p.terminate()
        for p in procs:
            try:p.wait(10)
            except subprocess.TimeoutExpired:p.kill();p.wait()

if __name__=='__main__':
    refs={x[0]:x[5] for x in map(json.loads,open('runs/r177/compare.jsonl'))}
    refs.update({x['i']:x['sha'] for x in map(json.loads,open('runs/r178/fallback.jsonl'))})
    assert len(refs)==50 and all(refs.values())
    main(Path(sys.argv[1]).resolve(),Path(sys.argv[2]).read_text().splitlines())
