"""Bounded public PumpPortal new-token observer. No trading keys or user URLs fetched."""
import asyncio,json,sys,time
import websockets

async def run(seconds):
    end=time.monotonic()+seconds
    print(json.dumps({'kind':'start','t':time.time(),'seconds':seconds}),flush=True)
    while time.monotonic()<end:
        try:
            async with websockets.connect('wss://pumpportal.fun/api/data',open_timeout=8,ping_interval=20,ping_timeout=20,max_size=2<<20) as ws:
                await ws.send(json.dumps({'method':'subscribeNewToken'}))
                print(json.dumps({'kind':'subscribed','t':time.time()}),flush=True)
                while time.monotonic()<end:
                    try:
                        raw=await asyncio.wait_for(ws.recv(),timeout=max(1,end-time.monotonic()))
                    except asyncio.TimeoutError:
                        break
                    try:
                        event=json.loads(raw)
                    except ValueError:
                        continue
                    if event.get('txType')!='create':
                        continue
                    data=dict(event)
                    print(json.dumps({'kind':'create','t':time.time(),'mint':data.get('mint'),'uri':data.get('uri'),
                                      'name':data.get('name'),'symbol':data.get('symbol'),
                                      'has_image':bool(data.get('image') or data.get('imageUri') or data.get('image_uri')),
                                      'keys':sorted(data)},separators=(',',':')),flush=True)
        except Exception as e:
            print(json.dumps({'kind':'error','t':time.time(),'error':type(e).__name__}),flush=True)
            await asyncio.sleep(2)
    print(json.dumps({'kind':'end','t':time.time()}),flush=True)

if __name__=='__main__':
    asyncio.run(run(int(sys.argv[1])))
