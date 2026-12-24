"""Stream live.py JSONL into one Bitswap connection and independent offline receivers."""
import sys,time,json,subprocess,base64,threading,concurrent.futures,shutil,re
from pathlib import Path
from resolve import resolve,parse
from relay import header,frame,cid
docker=[shutil.which('docker') or '/Applications/Docker.app/Contents/Resources/bin/docker']
if not shutil.which('docker'):docker+=['--host','unix://'+str(Path.home()/'.docker/run/docker.sock')]
image='ipfs/kubo:v0.43.2'
run=docker+['run','--rm','--memory','256m','--entrypoint','sh','-i']
lock=threading.Lock()
def handle(row):
    if ('fast' in sys.argv or 'collect' in sys.argv) and row.get('uri'):
        mc,path=parse(row['uri'])
        if not path and re.fullmatch('bafkrei[a-z2-7]{52}',mc):
            with lock:
                proc.stdin.write((mc+'\n').encode());proc.stdin.flush()
                info,sep,data=proc.stdout.readline().partition(b' data=')
            row['metadata_reply']=time.time()
            if sep:
                body=base64.b64decode(data)
                assert 'b'+base64.b32encode(cid(body)).decode().rstrip('=').lower()==mc
                url=json.loads(body).get('image') or ''
                image_cid,path=parse(url)
                row.update(cid=image_cid,path=path,reason='' if image_cid else ('http' if url.startswith('http') else 'missing'),via='bitswap')
            else:row['via']='fallback'
    if 'collect' in sys.argv:
        row.setdefault('reason','metadata_unavailable' if 'via' in row else 'not_raw_metadata')
        row.setdefault('cid','')
        row.setdefault('path','')
        row['status']='collected' if row['cid'] else 'unresolved'
        return row
    if 'via' not in row or row['via']=='fallback':row=resolve(row)
    row['resolved']=time.time()
    c=row['cid']
    if not re.fullmatch('bafkrei[a-z2-7]{52}',c) or row['path']:
        row['status']='unsupported'
        return row
    with lock:
        proc.stdin.write((c+'\n').encode());proc.stdin.flush()
        info,sep,data=proc.stdout.readline().partition(b' data=')
    row['reply']=time.time()
    row['warm']=b'warm=true' in info
    if not sep:
        row['status']='DONT_HAVE' if b'DONT_HAVE' in info else 'no_block'
        return row
    raw=base64.b64decode(data)
    root=cid(raw)
    assert 'b'+base64.b32encode(root).decode().rstrip('=').lower()==c
    car=frame(header(root))+frame(root+raw)
    row.update(size=len(raw),car=len(car))
    res=subprocess.run(run+['--network','none','--tmpfs','/tmp:size=64m',image,'-c',Path('offline.sh').read_text(),'sh','recv',c],input=car,capture_output=True,timeout=12)
    row['status']='ok' if res.returncode==0 and res.stdout==raw else 'import_failed'
    row['done']=time.time()
    return row
def task(row):
    try:result=handle(row)
    except Exception as e:result=dict(row,status=type(e).__name__)
    print(json.dumps(result),flush=True)
if __name__=='__main__':
    script='read -r line; LAB_RSA=$(printf "%s" "$line" | base64 -d); export LAB_RSA; exec /probe stdin'
    with subprocess.Popen(run+['-v',str(Path('.lab-kubo/probe-final').resolve())+':/probe:ro',image,'-c',script],stdin=subprocess.PIPE,stdout=subprocess.PIPE) as proc:
        proc.stdin.write(base64.b64encode(subprocess.check_output(['openssl','genrsa','2048'],stderr=subprocess.DEVNULL))+b'\n')
        proc.stdin.flush()
        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            for line in sys.stdin:pool.submit(task,json.loads(line))
        proc.stdin.close()
