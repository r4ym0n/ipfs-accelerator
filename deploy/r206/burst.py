"""Offline fixture. Both origins are loopback servers. No paid traffic."""
import asyncio,base64,hashlib,io,json
from collections import Counter
from PIL import Image
from aiohttp import web
from aiohttp.test_utils import TestClient,TestServer
from logo import Gateway

def cid(data):
    return "b"+base64.b32encode(b"\1\x55\x12\x20"+hashlib.sha256(data).digest()).decode().lower().rstrip("=")

async def trial(limit):
    bodies={}
    metas=[]
    for i in range(6):
        buf=io.BytesIO()
        Image.new('RGB',(80,80),(i*35,0,0)).save(buf,'PNG')
        b=buf.getvalue()
        bodies[cid(b)]=b
        m=json.dumps({'image':'ipfs://'+cid(b)}).encode()
        bodies[cid(m)]=m
        metas.append(cid(m))
    attempts=Counter()
    async def handler(r):
        src=r.match_info['src']
        c=r.match_info['cid']
        attempts[src]+=1
        await asyncio.sleep(.005 if src=='pin' else .080)
        return web.Response(body=bodies[c])
    up=web.Application()
    up.router.add_get('/{src}/ipfs/{cid}',handler)
    async with TestServer(up) as u:
        g=Gateway(str(u.make_url('/local')),str(u.make_url('/pin')),delay=.01,rpm=limit)
        async with TestClient(TestServer(g.app(.01))) as client:
            async def run(c):
                r=await client.get('/metadata/'+c)
                assert r.status==200
                img=(await r.json())['image'][7:]
                r=await client.get('/logo/'+img)
                assert r.status==200
                with Image.open(io.BytesIO(await r.read())) as im:
                    im.load()
                    assert im.format=='WEBP'
            await asyncio.gather(*(run(c) for c in metas for _ in range(3)))
            print(json.dumps(dict(test='burst',limit=limit,requests=18,distinct=6,origins=attempts)))
            assert attempts['pin']==min(12,limit) and attempts['local']==12

async def main():
    for n in (0,3,9,30):
        await trial(n)
asyncio.run(main())
