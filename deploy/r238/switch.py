"""Same disposable Kubo throughout. Only toggle the isolated Flap warmer."""
import asyncio, http.client, json, os, signal, socket, subprocess, sys, tempfile, time
from pathlib import Path

import ab

BASE='http://127.0.0.1:30880'
API='http://127.0.0.1:30501'
DOCKER=['sudo','-n','docker']
now=time.monotonic

def log(event,**kw):
    print(json.dumps(dict(event=event,utc=time.time(),**kw)),flush=True)

def node_id():
    c=http.client.HTTPConnection('127.0.0.1',30501,timeout=3)
    try:
        c.request('POST','/api/v0/id',body=b'')
        return json.loads(c.getresponse().read())['ID']
    finally:
        c.close()

def fetch(cid,t):
    row={'stage':'meta'}
    try:
        image=ab.read(BASE,cid,t+5,True,row)
        row.update(image=image,meta_ms=round(1000*(now()-t),2),stage='image')
        ab.read(BASE,image,t+5,False,row)
        row['stage']='done'
    except Exception as e:
        row['error']=type(e).__name__
    elapsed=now()-t
    row['ms']=round(elapsed*1000,2)
    if elapsed>=5:
        row['error']='timeout'
    return row

class Trial(ab.Benchmark):
    def __init__(self):
        super().__init__((BASE,),0,5)
        self.phase=None
        self.end=0
        self.online=False
        self.dead_since=now()
        self.gaps=[]
    def connected(self):
        self.online=True
        self.ready.set()
        self.gaps.append((self.dead_since,now()))
        log('connected')
    async def receive(self):
        while True:
            try:
                await self.listen()
            except Exception as e:
                log('disconnected',reason=type(e).__name__)
            if self.online:
                self.dead_since=now()
            self.online=False
            self.ready.clear()
            await asyncio.sleep(3)
    def on_log(self,ev):
        t=now()
        try:
            c=ab.bsc.flap_log(ev)
            if c is None:
                log('unparsed',phase=self.phase)
                return
            token=c.token.lower()
        except Exception:
            log('unparsed',phase=self.phase)
            return
        if token in self.seen:
            return
        self.seen.add(token)
        if self.phase is None or t>=self.end:
            log('transition',cid=ab.service.root(c.metadata_ref))
            return
        kw=dict(phase=self.phase,token=token,received=time.time())
        try:
            cid=ab.root(c.metadata_ref)
        except Exception:
            log('sample',error='unsupported',**kw)
            return
        if len(self.pending)>=4:
            log('sample',cid=cid,error='busy',**kw)
            return
        async def run():
            row=await asyncio.to_thread(fetch,cid,t)
            log('sample',cid=cid,**kw,**row)
        task=asyncio.create_task(run())
        self.pending.add(task)
        task.add_done_callback(self.pending.discard)

    async def window(self,phase,seconds):
        await asyncio.wait_for(self.ready.wait(),45)
        self.phase=phase
        start=now()
        self.end=start+seconds
        log('begin',phase=phase,seconds=seconds)
        await asyncio.sleep(seconds)
        self.phase=None
        gaps=self.gaps+([] if self.online else [(self.dead_since,now())])
        missing=sum(max(0,min(b,self.end)-max(a,start)) for a,b in gaps)
        await asyncio.gather(*self.pending)
        log('end',phase=phase,feed_gap_s=round(missing,3))

def warm_start(folder):
    cmd=DOCKER+['compose','--env-file','/dev/null','-p',folder.name,'run','-d','--no-deps','--rm','--name',folder.name+'-warm']
    for item in ['APP_MODE=preheat','ENABLE_BSC=1','ENABLE_SOLANA=0','ENABLE_ADS=0','ENABLE_PINATA=0',
                 'ENABLE_FLAP=1','ENABLE_FOURMEME=0','ENABLE_SHRINE=0','LOGO_PREHEAT=0','API_PORT=21905',
                 'IPFS_API='+API,'IPFS_GATEWAY='+BASE]:
        cmd.extend(['-e',item])
    return subprocess.check_output(cmd+['accelerator'],text=True).strip().splitlines()[-1]

def warm_stop(container,folder):
    with (folder/'warmer.log').open('w') as out:
        subprocess.run(DOCKER+['logs',container],stdout=out,stderr=subprocess.STDOUT)
    subprocess.run(DOCKER+['stop','-t','20',container],stdout=subprocess.DEVNULL,check=True)

async def trial(folder,seconds,proc):
    for _ in range(25):
        if proc.poll() is not None:
            raise RuntimeError('lab Kubo exited')
        try:
            ident=node_id()
            break
        except OSError:
            await asyncio.sleep(1)
    else:
        raise RuntimeError('Kubo unavailable')
    log('node',identity=ident,base=BASE,pid=proc.pid)
    probe=ab.fetchd.ipfs_block_put(API,b'same-node-lab-probe')
    ab.fetchd.ipfs_api(API,'pin/add?arg='+probe,data=b'',timeout=4)
    obs=Trial()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM,asyncio.current_task().cancel)
    listener=asyncio.create_task(obs.receive())
    container=None
    try:
        await asyncio.sleep(min(60,seconds//2))
        for phase in ['A1','B1','B2','A2']:
            if phase=='B1':
                container=await asyncio.to_thread(warm_start,folder)
                for _ in range(40):
                    lines=await asyncio.to_thread(subprocess.check_output,DOCKER+['logs','--tail','150',container],stderr=subprocess.STDOUT)
                    if b'feed_connected' in lines:
                        break
                    await asyncio.sleep(1)
                else:
                    raise RuntimeError('warm subscription unavailable')
                log('warmer_on')
            if phase=='A2':
                await asyncio.to_thread(warm_stop,container,folder)
                container=None
                log('warmer_off')
                await asyncio.sleep(min(seconds//2,60))
            if proc.poll() is not None or node_id()!=ident:
                raise RuntimeError('Kubo changed')
            await obs.window(phase,seconds)
            if container:
                await asyncio.to_thread(subprocess.run,DOCKER+['exec',container,'python','health.py'],check=True)
        if node_id()!=ident:
            raise RuntimeError('identity mismatch')
        log('complete',identity=ident)
    finally:
        listener.cancel()
        await asyncio.gather(listener,return_exceptions=True)
        if container:
            await asyncio.to_thread(warm_stop,container,folder)

def main():
    folder=Path('runs')/sys.argv[1]
    seconds=int(sys.argv[2])
    assert folder.parent==Path('runs') and folder.name.isalnum() and 15<=seconds<=1800
    os.environ.update(BSC_WSS='wss://bsc-rpc.publicnode.com',AB_DECODE='1')
    for port in (30501,30880,21905):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            s.bind(('127.0.0.1',port))
    folder.mkdir()
    with tempfile.TemporaryDirectory() as tmp,(folder/'node.log').open('w') as out:
        proc=subprocess.Popen([str(Path('runs/r231/ab-kubo').resolve())],cwd=tmp,env=dict(os.environ,LAB_PREHEAT_RPC='1'),stdout=out,stderr=subprocess.STDOUT)
        try:
            asyncio.run(trial(folder,seconds,proc))
        finally:
            proc.terminate()
            proc.wait(10)

if __name__=='__main__':
    main()
