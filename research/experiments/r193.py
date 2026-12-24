"""Run on isolated VM with R193 seeded Kubo and accelerator binaries."""
import json, subprocess as sp, time, os, tempfile, hashlib, concurrent.futures
from pathlib import Path
import requests
root=Path("runs/r193").resolve()
cid=json.loads(Path("runs/r162/ids.jsonl").read_text().splitlines()[1])["image"]
sha=next(x["sha"] for x in map(json.loads,Path("runs/r162/dag.jsonl").read_text().splitlines()) if x["i"]==2)
def start(binary,port,*args):
 p=sp.Popen([root/binary,*args],cwd=d,stdout=log,stderr=log)
 procs.append(p)
 for _ in range(100):
  assert p.poll() is None
  try:
   requests.get(f"http://127.0.0.1:{port}/",timeout=1)
   return p
  except requests.ConnectionError:time.sleep(.1)
 raise TimeoutError()
def stop(p):
 p.terminate()
 try:p.wait(5)
 except sp.TimeoutExpired:p.kill();p.wait()
def add(data):
 r=requests.post(api+"/api/v0/add?cid-version=1&raw-leaves=true&pin=false",files={"file":("test.bin",data)},timeout=15)
 r.raise_for_status()
 return r.json()["Hash"]
def get(c,headers=None,method="GET"):
 return requests.request(method,"http://127.0.0.1:28080/ipfs/"+c,headers=headers,timeout=15)
api="http://127.0.0.1:30501"
gw="http://127.0.0.1:30880"
procs=[]
with tempfile.TemporaryDirectory() as d, (root/"test.log").open("w") as log:
 try:
  start("seeded",30880)
  data=b"".join(i.to_bytes(4,"little")*65536 for i in range(64))
  edge=add(data)
  big=add(data+b"!")
  for mb in (16,4):
   os.environ["GATEWAY_MAX_FILE_MB"]=str(mb)
   a=start("acceleratord",28080,"-socket",d+"/sock"+str(mb),"-kubo",api,"-gateway",gw,"-gateway-port","28080")
   for c,expected in ((edge,data),(big,data+b"!")):
    r=get(c)
    print(mb,len(expected),r.status_code,r.headers.get("X-Accelerator-Winner"),len(r.content),flush=True)
    assert r.status_code==200 and r.content==expected and (r.headers["X-Accelerator-Winner"]=="kubo_stream")== (len(expected)>mb<<20)
   h=get(big,method="HEAD")
   part=get(big,{"Range":"bytes=-31"})
   print("head/range",h.status_code,h.headers.get("Content-Length"),part.status_code,part.headers.get("Content-Range"),flush=True)
   assert h.status_code==200 and int(h.headers["Content-Length"])==len(data)+1 and not h.content and part.status_code==206 and part.content==data[-30:]+b"!"
   with concurrent.futures.ThreadPoolExecutor(6) as pool:
    assert all(pool.map(lambda _:get(big).content==data+b"!",range(6)))
   print("parallel 6/6",next(l.strip() for l in Path(f"/proc/{a.pid}/status").read_text().splitlines() if l.startswith("VmHWM")),flush=True)
   for i in range(3):
    r=get(cid)
    print("gold",mb,i,r.status_code,r.headers.get("X-Accelerator-Winner"),len(r.content),hashlib.sha256(r.content).hexdigest()==sha,flush=True)
    if r.status_code==200:
     assert hashlib.sha256(r.content).hexdigest()==sha
     break
    time.sleep(1)
   stop(a)
 finally:
  for p in reversed(procs):
   if p.poll() is None:stop(p)
