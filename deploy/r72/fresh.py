import os,sys,time,tempfile,subprocess,json
from pathlib import Path
import test72,lab72
os.umask(0o077)
d=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix='warm-'))
p=subprocess.Popen([sys.executable,'-B','/opt/ipfs-preheat70/service.py',str(d),'18772'],cwd=d)
try:
    for i in range(80):
        if p.poll() is not None:raise RuntimeError('early exit')
        if (d/'ready.json').exists():break
        time.sleep(.5)
    print('warm peers',json.loads((d/'ready.json').read_text())['peers'],flush=True)
    test72.main(d,150)
finally:
    if p.poll() is None:p.terminate()
    p.wait(timeout=35)
