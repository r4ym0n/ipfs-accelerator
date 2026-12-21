"""Reuse the paired gateway reader with Flap TokenCreated as T0."""
import asyncio, concurrent.futures as cf, json, sys, time
import websockets
import fetchd as f
import service
import pair

async def run(sec):
    async with websockets.connect('wss://bsc-rpc.publicnode.com',open_timeout=8,max_size=2<<20) as ws:
        async def call(i,method,params):
            await ws.send(json.dumps(dict(jsonrpc='2.0',id=i,method=method,params=params)))
            msg=json.loads(await asyncio.wait_for(ws.recv(),10))
            if msg.get('id')!=i or not msg.get('result'):
                raise ValueError('RPC rejected')
            return msg['result']
        if int(await call(1,'eth_chainId',[]),16)!=56:
            raise ValueError('wrong chain')
        sub=await call(2,'eth_subscribe',['logs',dict(address=f.FLAP_PORTAL,topics=[f.FLAP_TOPIC0])])
        end=time.monotonic()+sec
        while time.monotonic()<end:
            try:
                raw=await asyncio.wait_for(ws.recv(),end-time.monotonic())
            except asyncio.TimeoutError:
                break
            t=time.time()
            params=json.loads(raw).get('params',{})
            if params.get('subscription')!=sub: continue
            ev=params['result']
            if ev.get('removed') or ev['address'].lower()!=f.FLAP_PORTAL.lower() or ev['topics'][0]!=f.FLAP_TOPIC0: continue
            token='0x'+f.word(ev['data'],3)[-40:].lower()
            cand=f.flap_candidate_from_log(ev)
            meta=service.root(cand.metadata_ref) if cand else ''
            pair.emit(token=token,t0=t,meta=meta,uri_kind='root' if meta else 'unsupported')

if __name__=='__main__':
    pair.ports=dict(A='29881',B='18080')
    with cf.ThreadPoolExecutor(14) as a, cf.ThreadPoolExecutor(14) as b:
        pair.workers=dict(A=a,B=b)
        asyncio.run(run(int(sys.argv[1])))
    if not pair.seen: raise RuntimeError('no events')
