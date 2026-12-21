"""Single anonymous WebSocket greeting check. Do not send CONNECT or SUB."""
import asyncio,json,time,websockets
async def main():
    row=dict(at=time.time(),client=websockets.__version__,upgraded=False)
    try:
        async with websockets.connect('wss://prod-advanced.nats.realtime.pump.fun/',subprotocols=['nats'],origin='https://pump.fun',open_timeout=8,close_timeout=1,ping_interval=None,max_size=65536) as ws:
            row['upgraded']=True
            b=await asyncio.wait_for(ws.recv(),4)
            row['info']=b.startswith(b'INFO ' if isinstance(b,bytes) else 'INFO ')
    except Exception as e:
        row.update(error=type(e).__name__,status=getattr(getattr(e,'response',None),'status_code',None))
    row['ms']=round(1000*(time.time()-row['at']),1)
    print(json.dumps(row))
if __name__=='__main__':asyncio.run(main())
