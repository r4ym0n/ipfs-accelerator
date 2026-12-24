"""One public PumpDev launch feed. Join locally by mint to the existing PumpPortal subscription."""
import asyncio,websockets,time,sys,json,hashlib,re
events='--events' in sys.argv
def emit(**x):
    if not events:print(json.dumps(x),flush=True)
async def run(duration):
    async with websockets.connect('wss://pumpdev.io/ws',open_timeout=8,max_size=524288) as ws:
        await ws.send(json.dumps(dict(method='subscribeNewToken')))
        emit(start=time.time())
        end=time.monotonic()+duration
        while time.monotonic()<end:
            try:line=await asyncio.wait_for(ws.recv(),end-time.monotonic())
            except asyncio.TimeoutError:break
            t=time.time()
            obj=json.loads(line)
            if not isinstance(obj,dict):continue
            if isinstance(obj.get('data'),dict):obj=obj['data']
            mint=obj.get('mint')
            fields=sorted(k for k,v in obj.items() if v and re.fullmatch('[A-Za-z0-9_]{1,48}',k))
            if not isinstance(mint,str) or not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,48}',mint):
                emit(t=t,fields=fields);continue
            uri=str(obj.get('uri') or '').split('?')[0]
            if events:
                sig=obj.get('signature')
                if 'bondingCurveKey' in fields and isinstance(sig,str) and re.fullmatch('[1-9A-HJ-NP-Za-km-z]{64,88}',sig):
                    from resolve import parse
                    c,path=parse(uri)
                    if c and not path:
                        from dagrelay import binary
                        try:binary(c)
                        except ValueError:continue
                        print(json.dumps(dict(t0=t,chain='SOL',launchpad='Pump.fun',source='PumpDev',token=mint,tx=sig,uri='ipfs://'+c,meta=c)),flush=True)
                continue
            emit(t=t,mint=mint,fields=fields,uri=hashlib.sha256(uri.encode()).hexdigest() if uri else None,
                 image=any(v and re.search('image|logo|icon',k,re.I) for k,v in obj.items()))
        emit(end=time.time())
if __name__=='__main__':asyncio.run(run(int(sys.argv[1])))
