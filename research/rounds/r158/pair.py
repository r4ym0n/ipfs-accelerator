"""One processed stream, two external Kubo gateways. Emit ledger before dispatch."""
import asyncio, concurrent.futures as cf, json, sys, threading, time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[3]/'research/tools'))
import chain128
from race import fetch

lock=threading.Lock()
seen=set()

def log(**x):
    with lock:
        print(json.dumps(x),flush=True)

def read(arm,token,t,meta):
    row=dict(arm=arm,token=token,ms=None,start=round((time.time()-t)*1000,3))
    gw='http://127.0.0.1:'+ports[arm]
    try:
        im,row['meta_sha'],_,row['meta_state']=fetch(gw,meta,True,t+10)
        row.update(image=im,meta_ms=round((time.time()-t)*1000,3))
        _,row['logo_sha'],row['size'],row['image_state']=fetch(gw,im,False,t+10)
        ms=(time.time()-t)*1000
        if ms<=10000:
            row['ms']=round(ms,4)
    except Exception as e:
        row['error']=type(e).__name__
    log(**row)

def emit(**x):
    token=x.get('token')
    if not token or token in seen:
        return
    seen.add(token)
    log(token=token,t=x['t0'],uri=x['uri_kind'],meta=x['meta'])
    if x['meta']:
        for a in ('AB' if len(seen)%2 else 'BA'):
            workers[a].submit(read,a,token,x['t0'],x['meta'])

if __name__=='__main__':
    ports=dict(A='29881',B='18080')
    with cf.ThreadPoolExecutor(14) as a, cf.ThreadPoolExecutor(14) as b:
        workers=dict(A=a,B=b)
        chain128.emit=emit
        asyncio.run(chain128.run(int(sys.argv[1]),'api.mainnet.solana.com'))
    if not seen:
        raise RuntimeError('empty window')
