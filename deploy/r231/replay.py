"""VM only. Reuse the isolated R209 lab Kubo binary, never external nodes."""
import concurrent.futures
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

from PIL import Image
import fetchd

docker = ['sudo','-n','docker']
base=Path('runs')/os.getenv('LAB_ROUND','r231')
assert base.parent==Path('runs') and base.name[1:].isdigit() and base.name.startswith('r')
base.mkdir(exist_ok=True)
name = 'lab'+base.name[1:]+'-gateway'
seconds=int(os.getenv('LAB_SECONDS','90'))
assert 10<=seconds<=600
ids = Path(sys.argv[1]).read_text().splitlines()
assert len(set(ids)) == len(ids) == 50
assert all(fetchd.decode_cid(c) for c in ids)

def read(cid):
    conn=http.client.HTTPConnection('127.0.0.1',21904,timeout=6)
    t=time.monotonic()
    row=dict(cid=cid,kind='failed')
    try:
        conn.request('GET','/ipfs/'+cid)
        r=conn.getresponse()
        data=r.read(8*1024*1024+1)
        row.update(status=r.status,winner=r.getheader('X-Accelerator-Winner'),flight=r.getheader('X-Accelerator-Flight'))
        if r.status!=200 or len(data)>8*1024*1024:
            return row
        row['sha']=hashlib.sha256(data).hexdigest()
        if cid.startswith('bafk') and not fetchd.verify_block(fetchd.decode_cid(cid),data):
            raise ValueError('digest')
        if data.lstrip().startswith(b'{') and isinstance(json.loads(data),dict):
            row['kind']='json'
        else:
            with Image.open(io.BytesIO(data),formats=['PNG','JPEG','GIF','WEBP']) as im:
                im.load()
                row['kind']=im.format
    except Exception as e:
        row['error']=type(e).__name__
    finally:
        row['ms']=round((time.monotonic()-t)*1000,2)
        conn.close()
    return row

def replay(cid):
    first=read(cid)
    if os.getenv('LAB_REPEAT')=='1' and first.get('sha'):
        follow=read(cid)
        first['repeat']=dict(ms=follow['ms'],flight=follow.get('flight'),winner=follow.get('winner'),
                             matched=first['sha']==follow.get('sha'))
    return first

def run(tmp,live):
    for port in (30501,30880,30502,30881,21904,21905):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            s.bind(('127.0.0.1',port))
    control=None
    proc=subprocess.Popen([os.path.abspath(os.environ['AB_KUBO'])],cwd=tmp,env=dict(os.environ,LAB_PREHEAT_RPC=str(int(live))))
    try:
        if live:
            os.mkdir(tmp+'/control')
            control=subprocess.Popen([os.path.abspath(os.environ['AB_KUBO']),'control'],cwd=tmp+'/control')
        time.sleep(3)
        assert control is None or control.poll() is None
        assert proc.poll() is None
        cmd=docker+['compose','--env-file','/dev/null','-p',name+str(os.getpid()),'run','-d','--no-deps','--name',name]
        mode='full' if live else 'gateway'
        for setting in ['APP_MODE='+mode,'IPFS_GATEWAY=http://127.0.0.1:30880','IPFS_API=http://127.0.0.1:30501','API_PORT=21905','GATEWAY_PORT=21904','GATEWAY_BIND=127.0.0.1','ENABLE_PINATA=0','ENABLE_FILEBASE_FALLBACK=1','ENABLE_LEAF_FALLBACK=1','ENABLE_DAG_HTTP=1','ENABLE_DAG_BATCH=1','ENABLE_SOLANA=0','ENABLE_BSC=1','ENABLE_ADS='+str(int(live))]:
            cmd+=['-e',setting]
        subprocess.run(cmd+['accelerator'],check=True)
        try:
            for _ in range(30):
                time.sleep(.5)
                if not subprocess.run(docker+['exec',name,'python','health.py'],stderr=subprocess.DEVNULL).returncode:
                    break
            else: raise RuntimeError('health')
            if live:
                # Refuse to score preheat with a gateway-only Kubo fixture.
                api='http://127.0.0.1:30501'
                probe=fetchd.ipfs_block_put(api,b'lab231-local-pin-probe')
                fetchd.ipfs_api(api,'pin/add?arg='+probe,data=b'',timeout=3)
                started=time.monotonic()
                subprocess.run(docker+['exec','-e','AB_SECONDS='+str(seconds),'-e','AB_DECODE=1','-e','AB_BASELINE=http://127.0.0.1:30881',name,'python','ab.py'],timeout=seconds+20,check=True)
                time.sleep(max(0,seconds-time.monotonic()+started))
            else:
                with concurrent.futures.ThreadPoolExecutor(3) as pool:
                    for row in pool.map(replay,ids):
                        print(json.dumps(row),flush=True)
            subprocess.run(docker+['exec',name,'python','-c',"""import fetchd
print(fetchd.unix_post('/run/acc/engine.sock','/v1/peers',None,{},3,65536,method='GET').decode())"""],check=True)
        finally:
            with (base/(mode+'.log')).open('w') as log:
                subprocess.run(docker+['logs',name],stdout=log,stderr=log)
            subprocess.run(docker+['rm','-f',name],check=True)
    finally:
        if control is not None:
            control.terminate()
            control.wait(8)
        proc.terminate()
        proc.wait(8)

for live in ('--live-only' in sys.argv,):
    with tempfile.TemporaryDirectory() as tmp:
        run(tmp,live)
