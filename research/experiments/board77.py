"""Observe the public new-list subscription. Retain only public mint and CID candidates."""
import asyncio,json,time,re,os,sys,tempfile,collections
from pathlib import Path
from direct75 import FixedEndpoint
from explore_live import extract
def subscription():
    name=b'list/board_new/-'
    body=b'\x0a'+bytes([len(name)])+name+b'\x20\x01'
    return b'\x0a'+bytes([len(body)])+body
async def observe(seconds,log):
    counts=collections.Counter()
    try:
        async with FixedEndpoint('wss://stream-web.pump.fun/stream',proxy=None,open_timeout=10,close_timeout=2,max_size=8<<20) as ws:
            await ws.send(subscription())
            log(kind='sent')
            end=time.monotonic()+seconds
            while time.monotonic()<end:
                try:raw=await asyncio.wait_for(ws.recv(),end-time.monotonic())
                except asyncio.TimeoutError:break
                now=time.time()
                b=raw if isinstance(raw,bytes) else raw.encode()
                counts['frames']+=1
                if counts['frames']==1:
                    log(kind='first',size=len(b),binary=isinstance(raw,bytes))
                    continue
                if len(b)>16384:counts['large']+=1;continue
                ms,cs=extract(b)
                if cs:counts['roots']+=1
                if len(ms)==1 and len(cs)==1:
                    counts['unique']+=1
                    log(kind='hint',token=next(iter(ms)),image=next(iter(cs)),t0=now)
                if ms or cs:log(kind='fields',m=sorted(ms)[:30],c=sorted(cs)[:30],t0=now)
    except Exception as e:
        log(kind='error',error=type(e).__name__,http=getattr(getattr(e,'response',None),'status_code',None),close=getattr(getattr(e,'rcvd',None),'code',None))
    finally:log(kind='summary',counts=dict(counts))
if __name__=='__main__':
    os.umask(0o077)
    with tempfile.NamedTemporaryFile(mode='w',delete=False,dir='.',prefix='board-',suffix='.jsonl') as f:
        print(f.name,flush=True)
        def log(**r):
            if r['kind'] not in ('hint','fields'):print(r,flush=True)
            print(json.dumps(dict(at=time.time(),**r)),file=f,flush=True)
        asyncio.run(observe(int(sys.argv[1]),log))
