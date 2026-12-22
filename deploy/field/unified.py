"""Private Unix-socket worker. Only the Go frontend accepts client traffic."""
import asyncio
import os
import json
from collections import OrderedDict
from dataclasses import dataclass
import aiohttp
from aiohttp import web
from logo import Gateway, valid, verified_metadata, decode_cid, verify_block, varint

@dataclass
class Item:
    kind: str
    data: bytes
    image: str = ''

    def __len__(self):
        return len(self.data)


class NeedThumbnail(Exception):
    """Stop reading an original once the body identifies a large image."""

class Unified(Gateway):
    event = 'unified'

    def __init__(self, engine, pin, rpm, meta_delay=.025, image_delay=.05):
        super().__init__('http://engine', pin, image_delay, rpm=rpm if pin else 0)
        self.engine = engine
        self.meta_delay = meta_delay
        self.hints = OrderedDict()

    async def lifecycle(self, app):
        connector = aiohttp.UnixConnector(path=self.engine, limit=16)
        async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=4.8),
                                         auto_decompress=False) as self.origin:
            async for _ in super().lifecycle(app):
                yield

    def hint(self, cid, kind):
        self.hints[cid] = kind
        self.hints.move_to_end(cid)
        if len(self.hints) > 8192:
            self.hints.popitem(last=False)

    def lead(self, cid):
        return self.delay if self.hints.get(cid)=='logo' else self.meta_delay

    def inspect_prefix(self,url,response,buf):
        if not url.startswith('https://') or '?' in url or len(buf)<12:
            return
        if not (buf.startswith((b'\xff\xd8\xff',b'\x89PNG\r\n\x1a\n',b'GIF87a',b'GIF89a'))
                or (buf.startswith(b'RIFF') and buf[8:12]==b'WEBP')):
            return
        if max(response.content_length or 0,len(buf))>128*1024:
            raise NeedThumbnail()

    async def fetch(self, cid, src):
        remote = src == 'pinata'
        thumb = remote and self.hints.get(cid) == 'logo'
        url = self.urls[src] + '/ipfs/' + cid
        if thumb:
            url += self.params
        try:
            buf = await self.download(url, (512<<10) if thumb else (4<<20 if remote else 16<<20))
        except NeedThumbnail:
            self.hint(cid,'logo')
            if not self.budget.take():
                raise ValueError('budget') from None
            print(json.dumps(dict(event='pin_thumbnail_retry',cid=cid)),flush=True)
            thumb = True
            buf = await self.download(url+self.params,512<<10)
        if len(buf) <= 1<<20 and buf.lstrip().startswith(b'{'):
            image = await asyncio.to_thread(verified_metadata, cid, buf)
            return Item('metadata', buf, image)
        if remote:
            parsed = decode_cid(cid)
            if parsed[0] == 85 and verify_block(parsed, buf):
                thumb = False
            elif not thumb:
                size = varint(len(buf))
                node = b'\x08\x02\x12'+size+buf+b'\x18'+size
                if parsed[0]!=112 or not verify_block(parsed,b'\x0a'+varint(len(node))+node):
                    raise ValueError('cid_mismatch')
        return Item('logo',await self.convert(buf,thumb))

    def prefetch(self, cid, item):
        self.hint(cid, item.kind)
        image = item.image
        if image and image!=cid and image not in self.cache and image not in self.jobs:
            self.hint(image, 'logo')
            if len(self.jobs)<6:
                self.start_job(image)

    def accepted(self, cid, item):
        self.prefetch(cid,item)
        return item

    async def handle(self, request):
        cid = request.match_info['cid']
        if not valid(cid):
            raise web.HTTPBadRequest()
        hint = request.match_info['kind']
        if hint != 'auto':
            self.hint(cid,hint)
        if cid in self.cache:
            self.cache.move_to_end(cid)
            item,src,flight = self.cache[cid],'cache','hit'
            self.prefetch(cid,item)
        else:
            flight = 'join' if cid in self.jobs else 'new'
            if flight=='new' and len(self.jobs)>=8:
                raise web.HTTPServiceUnavailable()
            item,src = await asyncio.shield(self.start_job(cid))
            if item is None:
                raise web.HTTPBadGateway()
        return web.Response(body=item.data, headers={'X-Content-Kind':item.kind,
                             'X-Source':src,'X-Flight':flight})

    async def reserve(self,request):
        # Same rolling minute as previews and thumbnail retries.
        if os.getenv('GATEWAY_PINATA_RAW') != '1' or not self.budget.take():
            return web.Response(status=429)
        return web.Response(status=204)

    def app(self):
        app=web.Application()
        app.cleanup_ctx.append(self.lifecycle)
        app.router.add_post('/reserve', self.reserve)
        app.router.add_get('/{kind:auto|metadata|logo}/{cid}',self.handle,allow_head=False)
        return app


if __name__=='__main__':
    host = os.getenv('PINATA_HOST')
    pin = 'https://'+host if host and os.getenv('ENABLE_PINATA')=='1' else ''
    worker=Unified(os.environ['ACCELERATOR_SOCKET'],pin,int(os.getenv('PINATA_RPM','60')),
                   int(os.getenv('METADATA_DELAY_MS','25'))/1000,int(os.getenv('LOGO_DELAY_MS','50'))/1000)
    web.run_app(worker.app(),path=os.environ['UNIFIED_SOCKET'],access_log=None)
