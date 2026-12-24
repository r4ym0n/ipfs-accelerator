"""R183. One five-second deadline per independent Flap event and arm."""
import asyncio, hashlib, json, socket, subprocess, sys, tempfile, time
from pathlib import Path
import pilot
from live import cid,valid,pixels

def digest(b):
    return hashlib.sha256(b).hexdigest()

async def get(port,c,t,x):
    if not c or cid(c)!=c:raise ValueError('cid')
    reader,w=await asyncio.open_connection('127.0.0.1',port)
    try:
        w.write(f'GET /ipfs/{c} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUser-Agent: ipfs-accelerator-lab/0.3\r\nConnection: close\r\n\r\n'.encode())
        await w.drain()
        lines=(await reader.readuntil(b'\r\n\r\n')).decode('latin-1').split('\r\n')
        h={k.lower():v.strip() for k,v in (l.split(':',1) for l in lines[1:] if ':' in l)}
        x.update(header=pilot.ms(t),status=int(lines[0].split()[1]),winner=h.get('x-accelerator-winner'))
        if x['status']!=200:raise ValueError('status')
        if h.get('transfer-encoding','').lower()=='chunked':
            body=bytearray()
            while True:
                n=int((await reader.readline()).split(b';')[0],16)
                if n==0:
                    if (await reader.readline())!=b'\r\n':raise ValueError('trailer')
                    break
                if n<0 or n+len(body)>4<<20:raise ValueError('length')
                body+=await reader.readexactly(n)
                if await reader.readexactly(2)!=b'\r\n':raise ValueError('chunk')
            b=bytes(body)
        else:
            n=int(h.get('content-length','-1'))
            if not 0<n<=4<<20:raise ValueError('length')
            b=await reader.readexactly(n)
        if valid(c,b) is False:raise ValueError('digest')
        x.update(end=pilot.ms(t),size=len(b),sha=digest(b))
        return b
    finally:
        w.close()

async def request(port,c,t,x):
    x['stage']='meta'
    meta=await get(port,c,t,x.setdefault('meta',{}))
    x['stage']='parse'
    ref=cid(json.loads(meta).get('image'))
    if not ref:raise ValueError('unsupported')
    x.update(stage='image',ref=digest(ref.encode()),codec=ref[:4] if ref.startswith('b') else 'Qm')
    b=await get(port,ref,t,x.setdefault('image',{}))
    x['stage']='decode'
    await asyncio.to_thread(pixels,b)
    x['stage']='done'

async def arm(port,c,t):
    x={}
    try:
        await asyncio.wait_for(request(port,c,t,x),max(0,t+5-time.monotonic()))
    except Exception as e:
        x['error']=str(e) if type(e)==ValueError and str(e) in ('length','unsupported','digest','trailer','chunk','status') else type(e).__name__
    x['ms']=pilot.ms(t)
    return x

class Pair(pilot.Pilot):
    def on_log(self,ev,t):
        if ev['address'].lower()==pilot.PORTAL.lower():super().on_log(ev,t)

    async def process(self,t,token,site,ref,key):
        if not ref:
            pilot.emit('result',key=key,reason='unsupported')
            return
        a,b=await asyncio.gather(arm(29881,ref,t),arm(18080,ref,t))
        pilot.emit('result',key=key,A=a,B=b,root=digest(ref.encode()))

def main(root,seconds):
    for p in (29501,29502,29880,29881,18080):
        with socket.socket() as s:s.bind(('127.0.0.1',p))
    d=Path(tempfile.mkdtemp(dir=root.resolve()))
    procs=[]
    try:
        for name,cmd in [('A',['seeded','control']),('B',['seeded']),('engine',['acceleratord','-socket',str(d/'engine.sock'),'-kubo','http://127.0.0.1:29501','-gateway','http://127.0.0.1:29880','-gateway-port','18080'])]:
            wd=d/name
            wd.mkdir()
            with open(d/(name+'.log'),'w') as f:
                procs.append(subprocess.Popen([str((root if name=='engine' else Path(sys.argv[3]).resolve())/cmd[0])]+cmd[1:],cwd=wd,stdout=f,stderr=f))
        time.sleep(12)
        assert all(p.poll() is None for p in procs)
        pilot.Pilot=Pair
        asyncio.run(pilot.monitor(int(time.time())+1,seconds))
        assert all(p.poll() is None for p in procs)
    finally:
        for p in procs:p.terminate()
        for p in procs:
            try:p.wait(10)
            except subprocess.TimeoutExpired:p.kill();p.wait()

if __name__=='__main__':
    main(Path(sys.argv[1]).resolve(),int(sys.argv[2]))
