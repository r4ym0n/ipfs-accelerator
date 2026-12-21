import subprocess,sys,time,tempfile,os
from pathlib import Path
from service import stop
d=Path(__file__).resolve().parent
os.umask(0o077)
root=Path(tempfile.mkdtemp(prefix='preheat70-',dir=Path.cwd()/'runs'))
print(root,flush=True)
p=subprocess.Popen([sys.executable,d/'service.py',root,'18710'])
try:
    for _ in range(100):
        if p.poll() is not None:raise RuntimeError('startup')
        if (root/'ready.json').exists():break
        time.sleep(.5)
    subprocess.run([sys.executable,d/'compare.py',root,'90'],check=True)
finally:
    p.terminate()
    p.wait(35)
