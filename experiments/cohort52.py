"""Collect previously unseen processed launches, no browser or preheat feedback."""
import asyncio,json,sys,time
import pump_chain,logo_sources
from live_compare import ROOT
from ws_user import user
def prior():
    m={}
    for p in sorted((ROOT/'runs').glob('*/events.jsonl')):
        if p.parent.name.startswith('cohort52-'):continue
        with p.open() as f:
            for line in f:
                try:x=json.loads(line)
                except ValueError:continue
                if x.get('kind') not in ('chain','request') or not x.get('slot') or not x.get('token') or not x.get('tx'):continue
                key=x['token']
                if key not in m or x['t0']<m[key][0]:m[key]=(x['t0'],p.parent.name)
    return m
async def collect(seconds,log,gw,pool):
    seen=prior()
    start=len(seen)
    limit=max(320,1050-start)
    log(kind='cohort',prior=start,target=limit,files=sorted(set(p for _,p in seen.values())))
    class Complete(Exception):pass
    def emit(**x):
        if 'token' not in x:
            log(kind='subscription',**x);return
        if x['token'] in seen:return
        seen[x['token']]=None
        log(kind='chain',**x)
        pool.submit(user,'independent',gw,x,log)
        if len(seen)-start>=limit:raise Complete
    pump_chain.emit=emit
    end=time.monotonic()+seconds
    failures=0
    while time.monotonic()<end:
        before=len(seen)
        try:
            await pump_chain.run(end-time.monotonic(),'api.mainnet.solana.com')
            break
        except Complete:break
        except Exception as exc:
            status=getattr(getattr(exc,'response',None),'status_code',None)
            log(kind='gap',error=type(exc).__name__,status=status)
            if status in (401,403,429):break
            failures=failures+1 if len(seen)==before else 0
            if failures>5:break
            await asyncio.sleep(min(30,3*2**failures))
    log(kind='stop',received=len(seen)-start,unique=len(seen))
if __name__=='__main__':logo_sources.main(1200,'cohort52',collect)
