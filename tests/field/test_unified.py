import pytest
import settings
import asyncio
import io
import json
import base64
import hashlib
from PIL import Image
from aiohttp.test_utils import TestClient,TestServer
from unified import Unified

def raw(b):
    return 'b'+base64.b32encode(b'\1\x55\x12\x20'+hashlib.sha256(b).digest()).decode().lower().rstrip('=')

@pytest.mark.parametrize("key,value",[("IPFS_ACCELERATION_MODE","bad"),("LOGO_SIZE","0"),("LOGO_QUALITY","110"),("ENABLE_PINATA","bad"),("PINATA_RPM","-1")])
def test_settings(monkeypatch,key,value):
    monkeypatch.setenv('IPFS_API','http://127.0.0.1:5011')
    monkeypatch.setenv('IPFS_GATEWAY','http://127.0.0.1:8080')
    monkeypatch.setenv('ENABLE_GATEWAY','1')
    monkeypatch.setenv('PINATA_HOST','')
    monkeypatch.setenv(key,value)
    with pytest.raises(settings.ConfigError):
        settings.config()

def test_unified(tmp_path):
    async def run():
        f=io.BytesIO()
        Image.new('RGB',(512,200),'blue').save(f,'PNG')
        b=f.getvalue()
        image=raw(b)
        m=json.dumps({'image':'ipfs://'+image}).encode()
        cid=raw(m)
        rows={image:b,cid:m}
        calls=[]
        u=Unified(str(tmp_path/'missing'),'https://test.invalid',30)
        async def download(url,limit):
            key=url.split('/')[-1].split('?')[0]
            calls.append(key)
            await asyncio.sleep(.015)
            return rows[key]
        u.download=download
        async with TestClient(TestServer(u.app())) as c:
            rs=await asyncio.gather(*(c.get('/auto/'+cid) for _ in range(10)))
            for r in rs:
                assert r.status==200 and await r.read()==m
            assert sum(r.headers['X-Flight']=='join' for r in rs)==9
            r=await c.get('/auto/'+image)
            assert r.headers['X-Content-Kind']=='logo'
            assert Image.open(io.BytesIO(await r.read())).size==(240,94)
            assert calls==[cid,image]
            assert (await c.get('/auto/'+image)).headers['X-Flight']=='hit'
            rows[raw(b'other')]=m
            assert (await c.get('/auto/'+raw(b'other'))).status==502
    asyncio.run(run())

def test_large_prefix_budget(tmp_path):
    from types import SimpleNamespace
    from unified import NeedThumbnail
    u=Unified(str(tmp_path/'none'),'https://test.invalid',1)
    response=SimpleNamespace(content_length=4000000)
    url='https://test.invalid/ipfs/test'
    u.inspect_prefix(url,response,b'{"image": "example"}')
    prefix=b'\x89PNG\r\n\x1a\n'+bytes(16)
    u.inspect_prefix(url+'?img-width=240',response,prefix)
    u.inspect_prefix('http://engine/ipfs/test',response,prefix)
    with pytest.raises(NeedThumbnail):
        u.inspect_prefix(url,response,prefix)
    async def test():
        f=io.BytesIO()
        Image.new('RGB',(100,100),'blue').save(f,'WEBP')
        calls=[]
        async def download(url,limit):
            calls.append(url)
            u.inspect_prefix(url,response,prefix)
            return f.getvalue()
        u.download=download
        cid=raw(b'unseen')
        item=await u.fetch(cid,'pinata')
        assert item.kind=='logo' and len(calls)==2
        with pytest.raises(ValueError,match='budget'):
            await u.fetch(raw(b'another'),'pinata')
        assert len(calls)==3
    asyncio.run(test())

def test_raw_and_thumbnail_share_budget(tmp_path,monkeypatch):
    async def run():
        worker=Unified(str(tmp_path/'missing'),'https://example.invalid',2)
        async with TestClient(TestServer(worker.app())) as client:
            monkeypatch.setenv('GATEWAY_PINATA_RAW','0')
            assert (await client.post('/reserve')).status==429
            monkeypatch.setenv('GATEWAY_PINATA_RAW','1')
            assert worker.budget.take()
            assert (await client.post('/reserve')).status==204
            assert (await client.post('/reserve')).status==429
            assert not worker.budget.take()
    asyncio.run(run())
