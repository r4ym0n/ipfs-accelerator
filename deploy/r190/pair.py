"""R177. No redirects, no embedded resources. A/B from independent local repos."""
import random
import concurrent.futures as cf
import hashlib, http.client, json, socket, subprocess, sys, tempfile, time
from pathlib import Path
from live import cid,valid,pixels

def test(i,c,arm):
    assert cid(c)==c
    x=dict(i=i+1,arm=arm)
    h=http.client.HTTPConnection('127.0.0.1',29881 if arm=='A' else 18080,timeout=10)
    start=time.monotonic()
    def ms():return round(1000*(time.monotonic()-start),1)
    try:
        h.request('GET','/ipfs/'+c)
        r=h.getresponse()
        x.update(status=r.status,header=ms())
        if r.status==200:
            b=r.read((4<<20)+1)
            x['ms']=ms()
            if 0<len(b)<=4<<20 and r.length in (0,None) and valid(c,b) is not False:
                x.update(n=len(b),sha=hashlib.sha256(b).hexdigest())
                try:x['fmt']=pixels(b)[1]
                except Exception:
                    try:
                        o=json.loads(b)
                        x['fmt']='meta' if isinstance(o,dict) and 'image' in o else 'json'
                    except Exception:x['fmt']='other'
    except Exception as e:x['error']=type(e).__name__
    finally:
        h.close()
        x.setdefault('ms',ms())
        print(json.dumps(x),flush=True)

def main(root,rows):
    for p in (29501,29502,29880,29881,18080):
        with socket.socket() as s:s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1);s.bind(('127.0.0.1',p))
    d=Path(tempfile.mkdtemp(dir=Path('runs/r190').resolve()))
    procs=[]
    try:
        for name,cmd in [('A',['seeded','control']),('B',['seeded']),('engine',['acceleratord','-socket',str(d/'engine.sock'),'-kubo','http://127.0.0.1:29501','-gateway','http://127.0.0.1:29880','-gateway-port','18080'])]:
            wd=d/name
            wd.mkdir()
            with open(d/(name+'.log'),'w') as f:
                procs.append(subprocess.Popen([str(root/cmd[0])]+cmd[1:],cwd=wd,stdout=f,stderr=f))
        time.sleep(12)
        assert all(p.poll() is None for p in procs)
        with cf.ThreadPoolExecutor(8) as pool:
            order=list(range(len(rows)))
            random.Random(190).shuffle(order)
            for idx in range(0,len(rows),4):
                jobs=[pool.submit(test,i,rows[i],a) for i in order[idx:idx+4] for a in 'AB']
                for j in jobs:j.result()
    finally:
        for p in procs:p.terminate()
        for p in procs:
            try:p.wait(10)
            except subprocess.TimeoutExpired:p.kill();p.wait()

if __name__=='__main__':
    main(Path(sys.argv[1]).resolve(),Path(sys.argv[2]).read_text().splitlines())
