# /**source: 用户要求核查图片直推, summary: 仅观察公开新币页面默认接收的数据，保存公开地址与图片根及计数**/
from public_pages import *
from nats_frames import Reader
from explore_live import extract
import tempfile
PAGES['explore']='https://pump.fun/explore'
from bindings61 import bindings
async def sample(b,site,d):
    p=await b.new_page()
    cnt=collections.Counter()
    with (d/(site+'.jsonl')).open('x') as out:
        def log(kind,**kw):print(json.dumps(dict(kind=kind,at=time.time(),**kw)),file=out,flush=True)
        def socket(s):
            host=urlsplit(s.url).hostname or ''
            nats='nats.' in host
            reader=Reader()
            log('ws',host=host)
            num=0
            def receive(data):
                nonlocal num
                t=time.time();num+=1
                raw=data if isinstance(data,bytes) else data.encode()
                cnt['frames']+=1
                if len(raw)>4<<20:cnt['oversize']+=1;return
                if CID.search(raw):cnt['cid_frame']+=1
                if IMAGE.search(raw):cnt['image_field']+=1
                if host=='stream-web.pump.fun' and num>1:
                    ms,cs=extract(raw)
                    if len(ms)==len(cs)==1:log('hint',host=host,t=t,token=next(iter(ms)),image=next(iter(cs)))
                    elif cs:cnt['ambiguous']+=1
                try:
                    for topic,payload in (reader.feed(raw) if nats else [('',raw)]):
                        name=topic.partition('.')[0]
                        if name in ('coinImageUpdated','advancedNewCoinCreated','homeFeedNew'):cnt[name]+=1
                        if not payload:continue
                        try:obj=json.loads(payload)
                        except (UnicodeError,ValueError):cnt['non_json']+=1;continue
                        cnt['json']+=1
                        for mint,c in bindings(obj):
                            cnt['pair_fields']+=1
                            if c:log('hint',host=host,t=t,token=mint,image=c)
                            else:cnt['nonroot']+=1
                except Exception:cnt['decode_error']+=1
            s.on('framereceived',receive)
        p.on('websocket',socket)
        try:
            r=await p.goto(PAGES[site],wait_until='commit',timeout=18000)
            log('navigation',status=r.status)
            if r.status==200:
                await p.wait_for_timeout(85000)
                log('render',images=await p.locator('img').count())
        except Exception as e:log('error',error=type(e).__name__)
        finally:
            await p.close()
            log('end',counts=dict(cnt))
async def main():
    os.umask(0o077)
    d=Path(tempfile.mkdtemp(prefix='sources61-',dir=ROOT/'runs'));print(d,flush=True)
    async with async_playwright() as pw:
        for engine,sites in [(pw.chromium,['explore','axiom','padre','gmgn'])]:
            b=await engine.launch()
            await asyncio.gather(*(sample(b,s,d) for s in sites))
            await b.close()
if __name__=='__main__':asyncio.run(main())
