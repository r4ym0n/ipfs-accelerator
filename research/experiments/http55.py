"""Anonymous, bounded reads of verified historical IPFS metadata, no redirects."""
from pathlib import Path
import http.client,json,time,hashlib,os,tempfile,ssl
from live_compare import ROOT
def main():
    os.umask(0o077)
    d=Path(tempfile.mkdtemp(prefix='http55-',dir=ROOT/'runs'))
    print(d,flush=True)
    ref=Path((ROOT/'runs/logs/r51.log').read_text().splitlines()[0])
    inputs=[x for x in map(json.loads,(ref/'events.jsonl').open()) if x.get('ok')][:17]
    ctx=ssl.create_default_context()
    with (d/'events.jsonl').open('x') as f:
        def one(host,conn,e,mode,i,pos):
            tick=time.monotonic()
            r=dict(at=time.time(),host=host,idx=i,mode=mode,position=pos,ok=False)
            def ms():return round((time.monotonic()-tick)*1000,2)
            try:
                r['reused']=conn.sock is not None
                if conn.sock is None:conn.connect()
                r['connect']=ms()
                conn.request('GET','/ipfs/'+e['meta'],headers={'User-Agent':'ipfs-accelerator-research/1.0','Accept':'application/json'})
                res=conn.getresponse();r.update(status=res.status,headers=ms())
                if res.status==200:
                    b=res.read(1048577);r['bytes']=len(b)
                    r['ok']=hashlib.sha256(b).hexdigest()==e['metadata_sha']
                    if len(b)>1048576:conn.close()
                else:conn.close()
            except Exception as err:
                r['err']=type(err).__name__;conn.close()
            r['ms']=ms()
            print(json.dumps(r),file=f,flush=True)
            time.sleep(.55)
            return r.get('status') not in (401,403,429)
        for host in ['ipfs.filebase.io','gateway.pinata.cloud']:
            def client():return http.client.HTTPSConnection(host,context=ctx,timeout=6)
            keep=client()
            try:
                if not one(host,keep,inputs[0],'primer',0,0):continue
                stop=False
                for i,e in enumerate(inputs[1:],1):
                    for pos,mode in enumerate(['fresh','keep'][::(-1 if i%2 else 1)]):
                        c=keep if mode=='keep' else client()
                        try:stop=not one(host,c,e,mode,i,pos)
                        finally:
                            if c!=keep:c.close()
                        if stop:break
                    if stop:break
            finally:keep.close()
if __name__=='__main__':main()
