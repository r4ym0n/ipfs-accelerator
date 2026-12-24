"""Check for an unsolicited public feed on the exact observed route. No session, subscription or payload logs."""
import asyncio,time,json,re
from collections import Counter
from direct75 import FixedEndpoint
async def main():
    s=Counter()
    start=time.monotonic()
    try:
        async with FixedEndpoint('wss://stream-web.pump.fun/stream',open_timeout=10,close_timeout=1,max_size=2<<20,proxy=None,ping_interval=None) as ws:
            s['upgrade']=1
            end=time.monotonic()+25
            while time.monotonic()<end:
                try:raw=await asyncio.wait_for(ws.recv(),end-time.monotonic())
                except asyncio.TimeoutError:break
                b=raw if isinstance(raw,bytes) else raw.encode()
                s['frames']+=1
                s['binary']+=int(isinstance(raw,bytes))
                s['with_ipfs_root']+=int(bool(re.search(rb'(?:/ipfs/|ipfs://)(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})',b)))
    except Exception as e:
        s['error']=type(e).__name__
        s['status']=getattr(getattr(e,'response',None),'status_code',None)
        s['close']=getattr(getattr(e,'rcvd',None),'code',None)
    print(json.dumps(dict(duration=round(time.monotonic()-start,2),**s)))
if __name__=='__main__':asyncio.run(main())
