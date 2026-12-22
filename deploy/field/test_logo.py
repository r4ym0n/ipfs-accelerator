import asyncio, io, unittest
from aiohttp.test_utils import TestClient, TestServer
from PIL import Image
from logo import Gateway, logo, valid

CID='QmdY2JwMcMLKGHF7ZwEXcMBqsaCzK3dJZSgrGnHYK12aeg'
CID2='QmZ28kKRze28XomegVuE7BDTSZeQLSyoQ4wnSd4Gk1MGzb'

class Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.calls=[]
        self.g=Gateway('','',.01,1)
        self.c=TestClient(TestServer(self.g.app()))
        await self.c.start_server()
        self.addAsyncCleanup(self.c.close)
        self.route='/logo/'+CID
    async def test_merge(self):
        async def fetch(cid,s):
            self.calls.append(s)
            await asyncio.sleep(1 if s=='kubo' else .02)
            return b'x'
        self.g.fetch=fetch
        rs=await asyncio.gather(*(self.c.get(self.route) for _ in range(8)))
        self.assertEqual([r.headers['X-Logo-Flight'] for r in rs].count('join'),7)
        self.assertEqual((await self.c.get(self.route)).headers['X-Logo-Source'],'cache')
        self.assertEqual(self.calls,['kubo','pinata'])
    async def test_local(self):
        async def fetch(cid,s):
            self.calls.append(s)
            return b'x'
        self.g.fetch=fetch
        for cid in (CID,CID2,CID):
            self.assertEqual((await self.c.get('/logo/'+cid)).status,200)
        self.assertEqual(self.calls,['kubo']*3)
        self.assertEqual(self.g.used,1)
    async def test_fail(self):
        async def fail(cid,s):
            self.calls.append(s)
            raise ValueError('format')
        self.g.fetch=fail
        for _ in range(2):
            self.assertEqual((await self.c.get(self.route)).status,502)
        self.assertEqual(len(self.calls),4)
        self.assertEqual((await self.c.get('/logo/no')).status,400)
        self.assertEqual((await self.c.get('/ipfs/'+CID)).status,404)
        self.assertFalse(valid('bafkrei'+'a'*52))
    def test_animation(self):
        f=io.BytesIO()
        Image.new('RGB',(64,64),'blue').save(f,'WEBP',save_all=True,
            append_images=[Image.new('RGB',(64,64),'red')],duration=100)
        with Image.open(io.BytesIO(logo(f.getvalue(),True))) as im:
            self.assertFalse(im.is_animated)
            self.assertGreater(im.getpixel((0,0))[2],200)

    def test_image(self):
        f=io.BytesIO()
        Image.new('RGBA',(640,320),(1,2,3,128)).save(f,'PNG')
        with self.assertRaises(ValueError): logo(f.getvalue(),True)
        b=logo(f.getvalue(),False)
        self.assertEqual(logo(b,True),b)
        with Image.open(io.BytesIO(b)) as im:
            self.assertEqual(im.size,(240,120))
            self.assertEqual(im.mode,'RGBA')
if __name__=='__main__':unittest.main()
