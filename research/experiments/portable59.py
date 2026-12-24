"""Stdlib paired replay, identical executable inputs on VM and HK. Run from lab root."""
import contextlib,hashlib,http.client,json,os,re,subprocess,sys,tempfile,time
from pathlib import Path

def read(gateway,cid,role,result,t,limit):
    if not re.fullmatch('Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{58}',cid):raise ValueError('root')
    def ms():return (time.monotonic()-t)*1000
    result['step']=role
    result[role+'_start']=ms()
    left=10-ms()/1000
    if left<=0:raise TimeoutError
    c=http.client.HTTPConnection(gateway,timeout=left)
    try:
        c.request('GET','/ipfs/'+cid)
        r=c.getresponse()
        result[role+'_flight']=r.getheader('X-Lab-Flight')
        if r.status!=200:raise OSError('status')
        n=r.length
        first=r.read(1)
        result[role+'_first']=ms()
        b=first+r.read(limit)
        result[role+'_end']=ms()
        if not b or len(b)>limit or n not in (None,len(b)):raise ValueError('size')
        result[role+'_sha']=hashlib.sha256(b).hexdigest()
        if ms()>10000:raise TimeoutError
        return b
    finally:c.close()

def main(start):
    os.umask(0o077)
    lab=Path.cwd()
    manifest=lab/'input.json'
    if not manifest.exists():manifest=lab/'docs/results/r59-input.json'
    inputs=json.loads(manifest.read_text())
    d=Path(tempfile.mkdtemp(prefix='paired59-',dir=lab/'runs'))
    print(d,flush=True)
    work=d/'demand';work.mkdir()
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        def log(**kw):print(json.dumps(dict(at=time.time(),**kw)),file=f,flush=True)
        node=stack.enter_context(subprocess.Popen(['sh','-c','export LAB_P0=1 LAB_ROOT_HEADER=1; LAB_RSA="$(openssl genrsa -traditional 2048 2>/dev/null)" || exit 1; export LAB_RSA; exec "$1" native-b','lab',str(lab/'bin/checknode')],cwd=work,stdin=subprocess.PIPE,stdout=subprocess.PIPE))
        stack.callback(node.stdin.close)
        info=json.loads(node.stdout.readline())
        acc=stack.enter_context(subprocess.Popen([lab/'bin/acceleratord','-socket',work/'acc.sock','-kubo','unix://'+str(work/'lab-put.sock')],cwd=work))
        stack.callback(acc.terminate)
        for _ in range(80):
            if (work/'acc.sock').is_socket():break
            time.sleep(.05)
        assert (work/'acc.sock').is_socket() and time.time()<start
        log(kind='ready',peers=info['peers'],start=start)
        for i,s in enumerate(inputs):
            time.sleep(max(0,start+i*12-time.time()))
            t=time.monotonic()
            row=dict(kind='user',t0=time.time(),token=str(i),meta=s['meta'],ok=False)
            try:
                data=read(info['gateway'],s['meta'],'metadata',row,t,1<<20)
                ref=json.loads(data)['image'].split('?')[0].split('#')[0]
                cid=ref.split('/ipfs/',1)[-1].removeprefix('ipfs://')
                row['image']=cid
                if cid!=s['image']:raise ValueError('image')
                read(info['gateway'],cid,'logo',row,t,5<<20)
                row['ok']=True
            except Exception as e:row['error']=type(e).__name__
            log(**row)
        log(kind='end')
if __name__=='__main__':main(int(sys.argv[1]))
