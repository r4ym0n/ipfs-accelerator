import time,socket,subprocess,concurrent.futures,tempfile
from pathlib import Path
from probe import request
for port in (29502,29881):
    with socket.socket() as s:s.bind(('127.0.0.1',port))
wd=Path(tempfile.mkdtemp(dir='runs/r161'))
with open(wd/'kubo.log','w') as log:
    p=subprocess.Popen([str(Path('runs/r161/timeout').resolve()),'control'],cwd=wd,stdout=log,stderr=log)
    try:
        time.sleep(12)
        assert p.poll() is None
        with concurrent.futures.ThreadPoolExecutor(6) as pool:
            list(pool.map(lambda i:request(i-1,'A','write45'),[1,2,4,8,9,10]))
    finally:
        p.terminate()
        p.wait(10)
