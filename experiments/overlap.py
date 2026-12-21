"""Replay historical real images on fresh online nodes. No injected network delays."""
import concurrent.futures as cf
import contextlib,hashlib,http.client,json,os,tempfile,time
import sys
from pathlib import Path
from live_compare import ROOT,nodes,fetchd

def read(gw,c,sha,t):
    conn=http.client.HTTPConnection(gw.removeprefix('http://'),timeout=10)
    start=time.monotonic()
    r=dict(start_ms=round((start-t)*1000,2),ok=False)
    try:
        conn.request('GET','/ipfs/'+c)
        res=conn.getresponse()
        r.update(state=res.getheader('X-Lab-Flight'),written=int(res.getheader('X-Lab-Written') or 0),
                 age=int(res.getheader('X-Lab-Age') or 0),hot=res.getheader('X-Lab-Root-Hot'))
        data=res.read(5<<20)
        r.update(status=res.status,ok=res.status==200 and hashlib.sha256(data).hexdigest()==sha)
    except Exception as e:r.update(error=type(e).__name__)
    finally:conn.close()
    r['ms']=round((time.monotonic()-start)*1000,2)
    return r

def main():
    os.umask(0o077)
    os.environ.update(LAB_P0='1',LAB_ROOT_HEADER='1',RELAY_LAB_NATIVE='1')
    images={}
    for name in ('ws-n_vkn7st','ws-8hnp501l'):
        for x in map(json.loads,open(ROOT/'runs'/name/'events.jsonl')):
            if x['kind']=='user' and x['ok'] and x['logo_bytes']>262144:
                images[x['image']]=(x['logo_sha'],x['logo_bytes'])
    run=Path(tempfile.mkdtemp(dir=ROOT/'runs',prefix='overlap-'))
    print(run,flush=True)
    with contextlib.ExitStack() as stack:
        out=stack.enter_context(open(run/'events.jsonl','x'))
        def log(**r):print(json.dumps(r),file=out,flush=True)
        paired='--paired' in sys.argv
        arms=nodes(stack,run,log,['demand','merged'] if paired else ['cold','merged'])
        log(kind='mode',paired=paired)
        args,_,node,_=arms['merged']
        pool=stack.enter_context(cf.ThreadPoolExecutor(5))
        for i,(c,(sha,size)) in enumerate(sorted(images.items(),key=lambda p:-p[1][1])):
            if paired:
                heated,other=('merged','demand') if i%2==0 else ('demand','merged')
                args,_,node,_=arms[heated]
            else:
                heated,other='merged','cold' 
            t=time.monotonic()
            sock,api=args.accelerator_socket,args.ipfs_api
            body=dict(cid=c,api=api,limit=4<<20)
            def send(path,d):
                return json.loads(fetchd.unix_post(sock,path,json.dumps(d).encode(),{},7,4096))
            f=pool.submit(send,'/v1/warm',body)
            snapshot={}
            while not f.done() and time.monotonic()-t<4:
                # hot=True observes an active job without starting one.
                snapshot=send('/v1/demand',dict(body,hot=True))
                if snapshot.get('written',0)>1024:break
                time.sleep(.004)
            reads={k:pool.submit(read,arms[arm][0].ipfs_gateway,c,sha,t)
                   for k,arm in [('cold',other),('merged',heated)]}
            time.sleep(.015)
            reads['second']=pool.submit(read,args.ipfs_gateway,c,sha,t)
            if paired:reads['other_second']=pool.submit(read,arms[other][0].ipfs_gateway,c,sha,t)
            try:warm=f.result()
            except Exception as e:warm=dict(error=type(e).__name__)
            results={k:v.result() for k,v in reads.items()}
            node.stdin.write((json.dumps(dict(Op='audit',CID=c))+'\n').encode())
            node.stdin.flush()
            audit=json.loads(node.stdout.readline())
            log(kind='replay',heated=heated,cid=c,size=size,warm=warm,observed=snapshot,offline=audit.get('sha')==sha,**results)
        log(kind='end',n=len(images))
if __name__=='__main__':main()
