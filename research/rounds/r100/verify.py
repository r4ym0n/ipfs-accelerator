import json,concurrent.futures as cf,os,sys,tempfile,time,contextlib,subprocess
from pathlib import Path
import service
os.umask(0o077)
plan=json.loads(Path('plan.json').read_text())
d=Path(tempfile.mkdtemp(prefix='direct-',dir=Path.cwd()))
print(d,flush=True)
with contextlib.ExitStack() as stack:
    info,api,*_=stack.enter_context(service.node(d))
    socks={}
    for i,addr in enumerate(plan['targets']):
        p=d/str(i);p.mkdir()
        socks[i]=str(p/'a.sock')
        proc=subprocess.Popen(['/opt/lab92/acceleratord','-peers',addr,'-socket',socks[i],'-kubo',api],cwd=p)
        stack.callback(service.stop,proc)
    time.sleep(2)
    out=stack.enter_context((d/'events.jsonl').open('x'))
    def ask(i):
        t=time.monotonic()
        try:
            ack=service.f.direct_warm(socks[i],api,c,4<<20,6.5)
            status='ok' if ack.winner=='direct:'+plan['targets'][i].split('/')[-1] else 'wrong'
        except Exception as e:status=type(e).__name__
        return dict(i=i,cid=c,role=['meta','image'][j%2],ms=round((time.monotonic()-t)*1000,2),status=status)
    with cf.ThreadPoolExecutor(len(socks)) as pool:
        for j,c in enumerate(plan['jobs']):
            for x in pool.map(ask,socks):print(json.dumps(x),file=out,flush=True)
