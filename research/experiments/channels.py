"""Managed transports for the ongoing experiment. No host ports."""
import base64,hashlib,subprocess,threading,queue,itertools,os
from pathlib import Path
from contextlib import contextmanager
from realtime import docker,image
from dagrelay import check

@contextmanager
def process(role,name,net=None,executable='.lab-kubo/loop',sidecar=None):
    script='read -r line; LAB_RSA=$(printf "%s" "$line" | base64 -d); export LAB_RSA; '
    script+= 'exec sh /gateway.sh' if role=='gateway' else 'exec /probe "$1"'
    cmd=docker+['run','--rm','--name',name,'--no-healthcheck','-i','--memory','384m','--entrypoint','sh','--tmpfs','/tmp:size=96m']
    if sidecar:cmd+=['-v',str(Path(sidecar).resolve())+':/sidecar:ro']
    if net:cmd+=['--network',net]
    for src,dst in [(executable,'/probe'),('gateway.sh','/gateway.sh')]:
        cmd+=['-v',str(Path(src).resolve())+':'+dst+':ro']
    native=os.getenv('RELAY_LAB_NATIVE')=='1'
    if native:
        check(role in ('disk-a','disk-b','passive'),'native role')
        if role=='passive': executable='.lab-kubo/platform'
        cmd=['sh','-c',script.replace('/probe',executable),'sh',role.replace('disk-','native-')]
    else:
        cmd += [image,'-c',script,'sh',role]
    p=subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE)
    try:
        p.stdin.write(base64.b64encode(subprocess.check_output(['openssl','genrsa']+(['-traditional'] if os.getenv('RELAY_LAB_NATIVE')=='1' else [])+['2048'],stderr=subprocess.DEVNULL))+b'\n')
        p.stdin.flush()
        yield p
    finally:
        try:p.stdin.close()
        except BrokenPipeError:pass
        try:p.wait(timeout=14)
        except subprocess.TimeoutExpired:
            if native:p.terminate()
            else:subprocess.run(docker+['stop','-t','2',name],stdout=subprocess.DEVNULL)
            p.wait(timeout=6)
        p.stdout.close()

def send(p,data):
    p.stdin.write(data);p.stdin.flush()

@contextmanager
def gateway(name,executable=".lab-kubo/loop"):
    net=name+'-net'
    subprocess.check_call(docker+['network','create','--internal',net],stdout=subprocess.DEVNULL)
    try:
        with process('gateway',name,net,executable) as rx,process('publish',name+'-sender',net) as tx:
            dst=rx.stdout.readline().strip();src=tx.stdout.readline()
            check(dst and src,'startup')
            send(rx,src)
            addr=rx.stdout.readline()
            check(addr.strip().endswith(dst),'address')
            send(tx,addr)
            lock=threading.Lock()
            def push(c,raw,car):
                expected=c.encode()+b' '+hashlib.sha256(raw).hexdigest().encode()+b'\n'
                payload=expected+car
                with lock:
                    send(rx,expected)
                    check(rx.stdout.readline()==b'ready\n','gateway_down')
                    send(tx,str(len(payload)).encode()+b'\n'+payload)
                    result=tx.stdout.readline().decode().strip()
                check(result=='ok','push_'+result)
            yield push
    finally:subprocess.run(docker+['network','rm',net],stdout=subprocess.DEVNULL)

@contextmanager
def passive(name):
    with process('passive',name) as p:
        line=p.stdout.readline().split()
        check(len(line)==2 and line[0]==b'routing' and int(line[1])>0,'dht_bootstrap')
        replies={};lock=threading.Lock();ids=itertools.count()
        def read():
            for msg in p.stdout:
                tag,_,answer=msg.rstrip().partition(b' ')
                with lock:q=replies.get(tag)
                if q:q.put(answer)
        reader=threading.Thread(target=read,daemon=True);reader.start()
        def fetch(c):
            tag=str(next(ids)).encode();q=queue.Queue()
            try:
                with lock:
                    replies[tag]=q
                    send(p,tag+b' '+c.encode()+b'\n')
                reply=q.get(timeout=12)
                check(reply not in [b'unavailable',b'invalid'],'passive_miss')
                return base64.b64decode(reply,validate=True)
            finally:
                with lock:replies.pop(tag,None)
        try:yield fetch,int(line[1])
        finally:
            p.stdin.close()
            reader.join(timeout=12)

if __name__=='__main__':
    from dagrelay import file_car
    c='bafkreidqqaiwmuuynlu3igcpcbj2kkwtfstgx3d723ztuy2hwrupyeho5y'
    raw,car,_=file_car(c,lambda _:Path('.lab-kubo/real').read_bytes())
    with gateway('relay-check') as push:
        for _ in range(2):push(c,raw,car)
        print('HTTP verified twice',flush=True)
        assert subprocess.check_output(docker+['exec','relay-check','wget','-qO-','http://127.0.0.1:8080/ipfs/'+c])==raw
        print('independent GET verified',flush=True)
    with passive('relay-check-dht') as (fetch,n):
        print('DHT',n,flush=True)
        print('block',len(fetch(c)))
