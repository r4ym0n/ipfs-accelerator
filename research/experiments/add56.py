"""Re-add verified real files locally, not a launchpad upload or a transaction."""
from research_metrics import *
from live_compare import nodes,fetchd
import contextlib,os,tempfile,time,hashlib,http.client
def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1',LAB_HINT='1')
    d=Path(tempfile.mkdtemp(prefix='add56-',dir=ROOT/'runs'));print(d,flush=True)
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        def log(**v):print(json.dumps(dict(at=time.time(),**v)),file=f,flush=True)
        arms=nodes(stack,d,log,['demand','cold'])
        a=arms['demand'][0];b=arms['cold'][0]
        def get(c,h):
            conn=http.client.HTTPConnection(a.ipfs_gateway.removeprefix('http://'),timeout=8)
            try:
                conn.request('GET','/ipfs/'+c);r=conn.getresponse()
                data=r.read(5*1024*1024+1)
                assert r.status==200 and hashlib.sha256(data).hexdigest()==h
                return data
            finally:conn.close()
        for u in [x for x in read(folder(51)) if x.get('ok')][:15]:
            row={'kind':'add','token':u['token']}
            try:
                image=get(u['image'],u['logo_sha']);meta=get(u['meta'],u['metadata_sha'])
                for name,key,data in [('image','image',image),('metadata','meta',meta)]:
                    target=u[key];v=0 if target.startswith('Qm') else 1
                    start=time.monotonic()
                    got=fetchd.ipfs_add(b.ipfs_api,data,filename=name,pin=False,cid_version=v,raw_leaves=bool(v))
                    row[name+'_ms']=(time.monotonic()-start)*1000
                    row[name+'_same']=target==got
                    if target!=got:break
            except Exception as exc:row['error']=type(exc).__name__
            log(**row)
if __name__=='__main__':main()
