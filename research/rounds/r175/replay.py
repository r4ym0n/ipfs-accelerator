"""R176 historical recovery replay, localhost only."""
import concurrent.futures as cf
import hashlib, http.client, json, socket, subprocess, sys, tempfile, time
from pathlib import Path
from live import cid, valid, pixels

def test(i,row,arm):
    group,root,ref,sha=row
    start=time.monotonic()
    def ms():
        return round((time.monotonic()-start)*1000,2)
    def get(c,limit):
        if not c or cid(c)!=c: raise ValueError('cid')
        conn=http.client.HTTPConnection('127.0.0.1',29881 if arm=='A' else 18080,
                                        timeout=max(.01,10-ms()/1000))
        try:
            conn.request('GET','/ipfs/'+c)
            r=conn.getresponse()
            x['status']=r.status
            if r.status!=200:raise RuntimeError()
            b=r.read(limit+1)
            if len(b)>limit:raise OverflowError()
            return b
        finally:
            conn.close()
    x=dict(i=i,arm=arm,group=group,stage='meta')
    try:
        body=get(root,1<<20)
        x['meta_ms']=ms()
        c=cid(json.loads(body)['image'])
        if valid(root,body) is False or hashlib.sha256(c.encode()).hexdigest()!=ref:
            raise ValueError()
        x['stage']='image'
        b=get(c,16<<20)
        if hashlib.sha256(b).hexdigest()!=sha:raise ValueError()
        pixels(b)
        x['stage']='done'
        x['bytes']=len(b)
    except Exception as e:
        x['error']=type(e).__name__
    x['ms']=ms()
    print(json.dumps(x),flush=True)

def main(root,rows):
    for p in (29501,29502,29880,29881,18080):
        with socket.socket() as s:s.bind(('127.0.0.1',p))
    d=Path(tempfile.mkdtemp(dir=Path('runs/r176').resolve()))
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
            for idx in range(0,len(rows),4):
                jobs=[pool.submit(test,i,rows[i],a) for i in range(idx,min(idx+4,len(rows))) for a in 'AB']
                for j in jobs:j.result()
    finally:
        for p in procs:p.terminate()
        for p in procs:
            try:p.wait(10)
            except subprocess.TimeoutExpired:p.kill();p.wait()

if __name__=='__main__':
    main(Path(sys.argv[1]).resolve(),list(map(json.loads,open(sys.argv[2]))))
