import asyncio,json
from collections import Counter
from websockets.asyncio.server import serve
from direct75 import FixedEndpoint,session,candidate

def test_wire():
    async def run():
        sent=[]
        async def fixture(ws):
            await ws.send(b'INFO {}\r')
            await ws.send(b'\n')
            req=await ws.recv()
            sent.append(req.startswith(b'CONNECT ') and req.endswith(b'\r\nPING\r\n'))
            await ws.send(b'PING\r\nPONG\r\n')
            sent.append(await ws.recv()==b'PONG\r\n')
            sent.append(await ws.recv()==b'SUB homeFeedNew 1\r\nPING\r\n')
            msg=json.dumps({'name':'中文'},ensure_ascii=False).encode()
            await ws.send(b'PONG\r\nMSG homeFeedNew 1 '+str(len(msg)).encode()+b'\r\n'+msg[:10])
            await ws.send(msg[10:]+b'\r\n')
            await ws.wait_closed()
        stats=Counter()
        async with serve(fixture,'127.0.0.1',0) as srv:
            port=srv.sockets[0].getsockname()[1]
            async with FixedEndpoint(f'ws://127.0.0.1:{port}',proxy=None) as ws:
                await session(ws,'homeFeedNew',.2,dict,stats,lambda x:None)
        assert sent==[True]*3
        assert all(stats[k]==1 for k in ['info','connect_pong','sub_pong','messages'])
    asyncio.run(run())

def test_reject_stops_before_sub():
    class WS:
        def __init__(self):
            self.rx=iter([b'INFO {}\r\n',b'-ERR denied\r\n'])
        async def recv(self):return next(self.rx)
        async def send(self,x):assert b'SUB ' not in x
    s=Counter()
    asyncio.run(session(WS(),'homeFeedNew',1,dict,s,None))
    assert s['rejected_at']=='connect' and not s['sub_pong']

def test_classify():
    mint='HAcCiXUyRs4ygH6cEJSGbGkuh3pV1BEU6ud5wVVQKmXL'
    root='Qm'+'a'*44
    def obj(ref):return json.dumps({'mint':mint,'image':ref}).encode()
    assert candidate('homeFeedNew',obj('ipfs://'+root))==dict(mint=mint,image=root)
    assert candidate('homeFeedNew',obj('ipfs://'+root+'/sub')) is None
    assert not candidate('homeFeedNew',b'not JSON')
