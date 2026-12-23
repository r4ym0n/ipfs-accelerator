"""Bounded PumpDev create-event observer for source-latency comparison."""
import asyncio,json,sys,time
import websockets
async def main(seconds):
    end=time.monotonic()+seconds
    async with websockets.connect('wss://pumpdev.io/ws',open_timeout=8,ping_interval=20,ping_timeout=20,max_size=2<<20) as ws:
        await ws.send(json.dumps({'method':'subscribeNewToken'}))
        print(json.dumps({'kind':'connected','t':time.time()}),flush=True)
        while time.monotonic()<end:
            try:raw=await asyncio.wait_for(ws.recv(),timeout=max(1,end-time.monotonic()))
            except asyncio.TimeoutError:break
            try:data=json.loads(raw)
            except ValueError:continue
            event=data.get('data') if isinstance(data.get('data'),dict) else data
            mint=event.get('mint') or event.get('token')
            if event.get('txType') not in (None,'create') or not mint:
                continue
            print(json.dumps({'kind':'create','t':time.time(),'mint':mint,
                              'signature':event.get('signature'),'uri':event.get('uri') or event.get('metadataUri'),
                              'keys':sorted(event)},separators=(',',':')),flush=True)
asyncio.run(main(int(sys.argv[1]) if len(sys.argv)>1 else 240))
