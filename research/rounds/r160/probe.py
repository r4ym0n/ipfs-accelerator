"""Bounded IPFS file probes. No response bodies retained or embedded URLs fetched."""
import concurrent.futures as cf, hashlib, http.client, json, os, time, subprocess, socket, tempfile
from pathlib import Path
ids="""Qmd8zyZiMEAsWMtGAJTiWdKoutyEJbqzeFdNzPkmAW3fHy
QmaRZ3WHfgPi5TYwtAaE1v8NmTzggQZTBkDz7AcTqP13Jj
QmPtP8DVntYSGMGebfmTJ85s13gUwYM2Coka9uosp7zACs
QmTMHjh6J7aLoCUotayBgYAMMyPo4PLxBJkCgiYeWnczpo
QmdjPCgyhSv7YmtsY8saV39zdqW6iCoKWSCCEtVXn3s2YU
QmYy721wqFKaKtQmbvW6kNw4xbpMR2b4CHoFHkMP362XAo
QmVu2noy8xgJ319UQxvCokuQ1MnwHv9uv8YkfACDiABDmP
bafybeid5hrycwpdnjvoahidkmkasio4x6pomzdl63iktix3qbmwkvnidhq
bafkreihjj5c3bqwfdiiodrsag67ypubuyrmjrrjudw6z76jmtyi72msodu
bafkreicvgy3enqcdw4gv27d2iplz5tolv4surq5fcgeyjfqqjra33vkm3u""".splitlines()
def classify(d):
    if d.startswith(b'\x89PNG'): return 'png'
    if d.startswith(b'\xff\xd8'): return 'jpeg'
    if d.startswith(b'GIF8'): return 'gif'
    if d[8:12]==b'WEBP': return 'webp'
    if b'<svg' in d[:200].lower():return 'svg'
    if d.lstrip().startswith(b'{'):
        try:
            obj=json.loads(d)
            if isinstance(obj,dict) and 'image' in obj:return 'metadata'
            return 'json'
        except Exception: pass
    return 'other'
def request(i,arm,phase):
    c=ids[i]
    con=http.client.HTTPConnection('127.0.0.1',29881 if arm=='A' else 18080,timeout=33)
    x=dict(i=i+1,arm=arm,phase=phase,t=round(time.time(),2))
    t=time.monotonic()
    def ms():return round((time.monotonic()-t)*1000,1)
    try:
        con.request('GET','/ipfs/'+c,headers={'User-Agent':'ipfs-accelerator-lab/0.2'})
        res=con.getresponse()
        x.update(status=res.status,hdr=ms(),size=res.getheader('Content-Length'),mime=res.getheader('Content-Type','')[:60],winner=res.getheader('X-Accelerator-Winner'),state=res.getheader('X-Accelerator-Flight'))
        d=res.read(1)
        x['first']=ms()
        d+=res.read(16<<20)
        x.update(n=len(d),kind=classify(d))
        if res.status==200 and res.length in (0,None) and 0<len(d)<=16<<20:
            x['sha']=hashlib.sha256(d).hexdigest()
    except Exception as e:x['error']=type(e).__name__
    finally:
        con.close()
        x['ms']=ms()
        print(json.dumps(x),flush=True)
    return x
def pair(i,arm):
    x=request(i,arm,'cold')
    if x.get('sha'):
        request(i,arm,'repeat')
def run():
    for p in (29501,29502,29880,29881,18080):
        with socket.socket() as s:s.bind(('127.0.0.1',p))
    root=Path.cwd()
    d=Path(tempfile.mkdtemp(dir=root,prefix='tail-'))
    print(d,file=__import__('sys').stderr)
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
            jobs=[pool.submit(pair,i,a) for i in [8,1,0,2,3,4,5,6,7,9] for a in 'AB']
            for j in jobs:j.result()
    finally:
        for p in procs:p.terminate()
        for p in procs:p.wait(10)
if __name__=='__main__':run()
