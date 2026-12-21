"""Historical image replay via field engine and a separate, isolated Kubo."""
import os, concurrent.futures as futures
import hashlib, http.client, json, socket, subprocess, tempfile, time
from pathlib import Path

root=Path("runs/r154").resolve()
out=Path(tempfile.mkdtemp(dir=Path("runs/r157").resolve()))
uds=str(out/"engine.sock")
api="http://127.0.0.1:39657"
engine=Path("dist/ipfs-accelerator-0.2.0-linux-amd64/acceleratord").resolve()
def call(op, cid):
    c=http.client.HTTPConnection("localhost",timeout=8)
    c.sock=socket.socket(socket.AF_UNIX)
    c.sock.settimeout(8)
    try:
        c.sock.connect(uds)
        c.request("POST","/v1/"+op,json.dumps(dict(CID=cid,API=api,Limit=4<<20,Hot=True)))
        r=c.getresponse()
        body=r.read()
        return json.loads(body) if r.status==200 else {"status":r.status}
    finally:
        c.close()

def read(r,port=39656):
    c=http.client.HTTPConnection("127.0.0.1",port,timeout=9)
    try:
        c.request("GET","/ipfs/"+r["image"])
        resp=c.getresponse()
        data=resp.read((4<<20)+1)
        return dict(status=resp.status,ok=resp.status==200 and hashlib.sha256(data).hexdigest()==r["logo_sha"],
                    winner=resp.getheader("X-Accelerator-Winner"),state=resp.getheader("X-Accelerator-Flight"),
                    written=int(resp.getheader("X-Accelerator-Written") or 0))
    except Exception as e:
        return type(e).__name__
    finally:
        c.close()
def timed(fn,*args):
    t=time.monotonic()
    result=fn(*args)
    return {"ms":round((time.monotonic()-t)*1000,2),"result":result}
def run(pool,r):
    cid=r["image"]
    lead=pool.submit(timed,call,"warm",cid)
    time.sleep(.15 if r["bytes"]>262144 else .04)
    probe=call("demand",cid)
    if r["bytes"]>262144 and not os.getenv("FIXED"):
        for _ in range(100):
            if probe["state"]!="join_warm" or probe["written"]:
                break
            time.sleep(.01)
            probe=call("demand",cid)
    native=pool.submit(timed,read,r)
    join=pool.submit(timed,read,r,39658)
    return dict(cid=cid,bytes=r["bytes"],probe=probe,lead=lead.result(),join=join.result(),native=native.result())

for port in (39656,39657,39658):
    with socket.socket() as guard:
        guard.bind(("127.0.0.1",port))
print(out,flush=True)
procs=[]
try:
    for name,cmd in [("external",[root/"offline"]),("engine",[engine,"-socket",uds,"-kubo",api,"-gateway","http://127.0.0.1:39656","-gateway-port","39658"])]:
        with open(out/(name+".log"),"w") as f:
            procs.append(subprocess.Popen(cmd,cwd=out,stdout=f,stderr=f))
    time.sleep(5)
    assert all(p.poll() is None for p in procs)
    images={r["image"]:r for r in map(json.loads,open("runs/r148/chain.jsonl")) if r.get("logo_sha")}
    with futures.ThreadPoolExecutor(max_workers=4) as pool,open(out/"events.jsonl","w") as f:
        for r in sorted(images.values(),key=lambda r:-r["bytes"])[:12]:
            event=run(pool,r)
            print(json.dumps(event),file=f,flush=True)
finally:
    for p in reversed(procs):
        if p.poll() is None:
            p.terminate()
            p.wait(10)
