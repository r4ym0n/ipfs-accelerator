import asyncio,base64,hashlib,unittest
from aiohttp import web
from aiohttp.test_utils import TestClient,TestServer
from logo import Gateway,verified_metadata

IMAGE='QmdY2JwMcMLKGHF7ZwEXcMBqsaCzK3dJZSgrGnHYK12aeg'
BODY=('{"image":"ipfs://'+IMAGE+'"}').encode()
def raw(data):
    return 'b'+base64.b32encode(b'\1\x55\x12\x20'+hashlib.sha256(data).digest()).decode().lower().rstrip('=')

class Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.calls=[]
        self.bodies=[BODY,BODY]
        async def handler(req):
            i=int(req.match_info['n'])
            self.calls.append(i)
            return web.Response(body=self.bodies[i])
        app=web.Application()
        app.router.add_get('/{n}/ipfs/{cid}',handler)
        up=TestServer(app)
        await up.start_server()
        self.addAsyncCleanup(up.close)
        self.g=Gateway(str(up.make_url('/0')),str(up.make_url('/1')))
        self.images=[]
        async def fake(cid,s):
            self.images.append(cid)
            await asyncio.sleep(.02)
            return b'thumb'
        self.g.fetch=fake
        self.client=TestClient(TestServer(self.g.app(.2)))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)
        self.url='/metadata/'+raw(BODY)

    async def test_verified_race(self):
        self.bodies[0]=b'{"image":"bad"}'
        rs=await asyncio.gather(*(self.client.get(self.url) for _ in range(4)))
        for r in rs:
            self.assertEqual(await r.read(),BODY)
            self.assertEqual(r.headers['X-Metadata-Source'],'pinata')
        self.assertEqual(self.calls,[0,1])
        self.assertEqual((await self.client.get(self.url)).headers['X-Metadata-Source'],'cache')
        r=await self.client.get('/logo/'+IMAGE)
        self.assertIn(r.headers['X-Logo-Flight'],('join','hit'))
        self.assertEqual(self.images,[IMAGE])

    async def test_no_invalid_prefetch(self):
        self.bodies=[BODY+b' ',BODY+b' ']
        self.assertEqual((await self.client.get(self.url)).status,502)
        self.assertEqual(self.images,[])
        self.bodies[0]=BODY
        self.assertEqual((await self.client.get(self.url)).headers['X-Metadata-Source'],'kubo')
        self.assertEqual(self.calls,[0,1,0])

    async def test_verified_original(self):
        import io
        from PIL import Image
        f=io.BytesIO()
        Image.new('RGB',(128,128),'red').save(f,'JPEG')
        body=f.getvalue()
        async def read(url,limit):
            return body
        g=Gateway('','')
        g.download=read
        out=await g.fetch(raw(body),'pinata')
        with Image.open(io.BytesIO(out)) as im:
            self.assertEqual((im.format,im.size),('WEBP',(128,128)))
        with self.assertRaises(ValueError):
            await g.fetch(raw(body+b'x'),'pinata')

    def test_image_scope(self):
        for data in [b'{}',b'{"image":"https://localhost/test"}',BODY.replace(b'"}',b'/logo.png"}')]:
            self.assertEqual(verified_metadata(raw(data),data),'')
        for data in [b'[]',b'<html>']:
            with self.assertRaises(ValueError):verified_metadata(raw(data),data)
