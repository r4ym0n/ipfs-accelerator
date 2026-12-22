"""Run the R183 paired client with process sampling and hard stop guards."""
import asyncio, json, pathlib, time, os, signal, shutil, socket, subprocess, sys, tempfile
from pathlib import Path
from live_pair import Pair,pilot

base=Path('runs/r191').resolve()
mode=sys.argv[1]
duration=int(sys.argv[2])
node=Path(sys.argv[3]).resolve()/'seeded'
work=Path(tempfile.mkdtemp(dir=base,prefix='window-'))
project='lab191-'+work.name
compose=['sudo','-n','docker','compose','--env-file',str(work/'flags'),'-p',project]
def call(cmd):
    return subprocess.check_output(cmd,text=True,timeout=20).strip()
def procstat(pid):
    folder=Path('/proc')/str(pid)
    status=dict(x.split(':',1) for x in (folder/'status').read_text().splitlines())
    return dict(pid=pid,rss_kb=int(status['VmRSS'].split()[0]),threads=int(status['Threads']),fd=len(list((folder/'fd').iterdir())))
def sample(procs):
    for role,p in procs.items():
        if p.poll() is not None:raise RuntimeError('exited '+role)
    x={k:procstat(p.pid) for k,p in procs.items()}
    if mode=='compose':
        cont=call(compose+['ps','-q','accelerator'])
        state=call(['sudo','-n','docker','inspect','--format','{{.State.Health.Status}} {{.RestartCount}} {{.State.Pid}}',cont]).split()
        if state[:2]!=['healthy','0']:raise RuntimeError('container unhealthy')
        # PID 1 is docker-init. Sample the container's aggregate usage instead.
        stats=call(['sudo','-n','docker','stats','--no-stream','--format','{{.MemUsage}}|{{.PIDs}}',cont])
        x['container']=dict(init=state[2],stats=stats)
    x['client']=procstat(os.getpid())
    x['free_mb']=shutil.disk_usage(base).free//(1<<20)
    x['time']=time.time()
    if x['free_mb']<2048:raise RuntimeError('disk budget')
    with open(base/'resource.jsonl','a') as f:print(json.dumps(x),file=f)

async def watch(procs):
    pilot.Pilot=Pair
    job=asyncio.create_task(pilot.monitor(int(time.time())+1,duration))
    while not job.done():
        await asyncio.to_thread(sample,procs)
        await asyncio.wait([job],timeout=60)
    await job
    await asyncio.to_thread(sample,procs)

def main():
    if mode not in ('compose','binary'):raise ValueError()
    for port in (29501,29502,29880,29881,18080,28491):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            s.bind(('127.0.0.1',port))
    procs={}
    def start(role,cmd):
        wd=work/role
        wd.mkdir()
        with open(work/(role+'.log'),'w') as log:
            procs[role]=subprocess.Popen(cmd,cwd=wd,stdout=log,stderr=log)
    container=False
    try:
        start('A',[node,'control'])
        start('B',[node])
        if mode=='binary':
            start('engine',[Path('runs/r190/acceleratord').resolve(),'-socket',work/'engine.sock','-kubo','http://127.0.0.1:29501','-gateway','http://127.0.0.1:29880','-gateway-port','18080'])
        else:
            (work/'flags').write_text('''IPFS_API=http://127.0.0.1:29501
IPFS_GATEWAY=http://127.0.0.1:29880
ENABLE_FEED=0
ENABLE_ADS=0
ENABLE_GATEWAY=1
ENABLE_FILEBASE_FALLBACK=1
ENABLE_LEAF_FALLBACK=1
API_PORT=28491
GATEWAY_PORT=18080
''')
            container=True
            time.sleep(4)
            subprocess.run(compose+['up','-d','--no-build','--wait','--wait-timeout','60'],check=True,stdout=sys.stderr,timeout=85)
        time.sleep(12)
        asyncio.run(watch(procs))
    finally:
        if container:
            try:
                with open(work/'engine.log','w') as f:
                    subprocess.run(compose+['logs','--no-log-prefix','--no-color'],stdout=f,timeout=30)
            finally:
                subprocess.run(compose+['down','--volumes'],stdout=sys.stderr,timeout=60)
        for p in procs.values():p.terminate()
        for p in procs.values():
            try:p.wait(10)
            except subprocess.TimeoutExpired:p.kill();p.wait()
    (base/'complete').write_text(str(time.time()))

if __name__=='__main__':
    os.environ.update(ENABLE_LEAF_FALLBACK='1',ENABLE_FILEBASE_FALLBACK='1')
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(1))
    with open(base/'events.jsonl','x') as out:
        sys.stdout=out
        main()
