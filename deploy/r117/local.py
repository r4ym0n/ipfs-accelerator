import socket,time,subprocess,sys,os,json
from pathlib import Path
from compare import snap
os.umask(0o077)
d=Path(__file__).resolve().parent
w=Path('warm').resolve()
w.mkdir()
with socket.socket() as s:
    s.bind(('127.0.0.1',0))
    port=s.getsockname()[1]
p=subprocess.Popen([sys.executable,d.parent/'r70/service.py',w,str(port)])
try:
    for _ in range(100):
        if p.poll() is not None:raise RuntimeError('startup')
        if (w/'ready.json').exists():break
        time.sleep(.5)
    time.sleep(8)
    for step in ('before','after'):
        v=snap(port)
        (w/(step+'.json')).write_text(json.dumps(v))
        print(step,v['counters'].get('feed_mints'),flush=True)
        if step=='before':subprocess.run([sys.executable,d/'run.py','90','rev'],check=True)
finally:
    p.terminate()
    p.wait(35)
