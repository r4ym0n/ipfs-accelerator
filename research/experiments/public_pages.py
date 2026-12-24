# /**source: 用户要求在 VM 评估主流平台, summary: 观察公开页面默认收到的帧和图片请求中的公开 CID，不记录原始消息或请求参数**/
import hashlib,asyncio,collections,json,os,re,sys,time
from pathlib import Path
from urllib.parse import urlsplit,unquote
from playwright.async_api import async_playwright
ROOT=Path(__file__).resolve().parents[2]
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(ROOT/'.browser-cache')
PAGES={
 'ray':'https://raydium.io/launchpad/',
 'gmgn':'https://gmgn.ai/?chain=sol',
 'axiom':'https://axiom.trade/pulse',
 'padre':'https://trade.padre.gg/memecoin-trading/solana',
 'dex':'https://dexscreener.com/new-pairs/solana',
 'four':'https://four.meme/en',
 'flap':'https://flap.sh/',
 'pump':'https://pump.fun/coin/HAcCiXUyRs4ygH6cEJSGbGkuh3pV1BEU6ud5wVVQKmXL',
}
CID=re.compile(rb'(?<![a-zA-Z0-9])(?:Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})(?![a-zA-Z0-9])')
MINT=re.compile(rb'(?<![a-zA-Z0-9])[1-9A-HJ-NP-Za-km-z]{28,40}pump(?![a-zA-Z0-9])')
IMAGE=re.compile(rb'"(?:image|image_uri|imageUrl|logo|logoUri|imgUrl|icon)"\s*:\s*"[^"]{2}',re.I)
async def observe(browser,site,run,seconds):
    out=(run/(site+'.jsonl')).open('x')
    def log(kind,**data):print(json.dumps(dict(kind=kind,at=time.time(),**data)),file=out,flush=True)
    cnt=collections.Counter()
    ctx=await browser.new_context()
    page=await ctx.new_page()
    def incoming(data):
        t=time.time()
        binary=isinstance(data,bytes)
        raw=data if binary else data.encode()
        cnt['binary' if binary else 'text']+=1
        if len(raw)>4<<20:
            cnt['oversize']+=1
            return
        if IMAGE.search(raw):cnt['image_fields']+=1
        roots=set(CID.findall(raw))
        # Only public pump-suffixed mint strings, not arbitrary base58 data.
        mints=set(MINT.findall(raw)) if b'pump' in raw else set()
        if site in ('four','flap'):
            mints.update(k.lower() for k in re.findall(rb'0x[a-fA-F0-9]{40}(?![a-fA-F0-9])',raw))
            logos={hashlib.sha256(addr).hexdigest() for addr in re.findall(rb'https://static\.four\.meme/[A-Za-z0-9_./%-]+',raw)}
            if logos:log('cdn',t=t,images=sorted(logos))
        if roots:cnt['cid_frames']+=1
        if roots or mints:
            log('frame',t=t,roots=sorted(c.decode() for c in roots),mints=sorted(c.decode() for c in mints))
    def opened(ws):
        cnt['sockets']+=1
        ws.on('framereceived',incoming)
        ws.on('socketerror',lambda _:cnt.update(['socket_error']))
    def req(r):
        if r.resource_type!='image':return
        cnt['images']+=1
        if site=='four' and r.url.startswith('https://static.four.meme/'):
            log('cdn_req',digest=hashlib.sha256(r.url.split('?')[0].encode()).hexdigest())
        roots=set(CID.findall(unquote(r.url).encode()))
        if roots:log('image_request',roots=sorted(c.decode() for c in roots))
    pending=set()
    async def observe_list(resp):
        if resp.status!=200 or resp.request.resource_type not in ('xhr','fetch'):return
        host=urlsplit(resp.url).hostname or ''
        domain={'ray':'raydium.io','flap':'flap.sh','pump':'pump.fun'}.get(site)
        if not domain or not (host==domain or host.endswith('.'+domain)):return
        if 'application/json' not in resp.headers.get('content-type',''):return
        try:
            if int(resp.headers.get('content-length','0'))>2<<20:return
            body=await resp.body()
            if len(body)>2<<20:return
            t=time.time()
            obj=json.loads(body)
            cnt['public_json']+=1
        except Exception:return
        def scan(obj,depth=0):
            if depth>12:return
            if isinstance(obj,list):
                for x in obj:scan(x,depth+1)
            if not isinstance(obj,dict):return
            image=meta=''
            for k,v in obj.items():
                if isinstance(v,(list,dict)):scan(v,depth+1)
                elif isinstance(v,str) and len(v)<2048:
                    name=k.lower().replace('_','')
                    if name in ('image','imageuri','imageurl','imgurl','logo','logourl','logouri','icon','iconurl'):
                        cnt['json_image_values']+=1
                        m=CID.search(v.encode())
                        if m:image=m[0].decode()
                    if name in ('uri','meta','metadata','metaurl','metauri','metadatauri','metadataurl'):
                        m=CID.search(v.encode())
                        if m:meta=m[0].decode()
            if image or meta:log('list',t=t,image=image,meta=meta)
        scan(obj)
    def response(resp):
        task=asyncio.create_task(observe_list(resp))
        pending.add(task)
        task.add_done_callback(pending.discard)
    if site in ('flap','ray','pump'):page.on('response',response)
    page.on('websocket',opened)
    page.on('request',req)
    log('begin',site=site,browser=browser.browser_type.name,version=browser.version)
    try:
        resp=await page.goto(PAGES[site],wait_until='commit',timeout=25000)
        log('navigation',status=resp.status if resp else None,host=urlsplit(page.url).hostname)
        if resp and resp.status==200:
            await page.wait_for_timeout(seconds*1000)
            log('state',host=urlsplit(page.url).hostname,rendered_images=await page.locator('img').count())
    except Exception as e:log('failure',error=type(e).__name__)
    finally:
        if site in ('flap','ray','pump'):page.remove_listener('response',response)
        for t in pending:t.cancel()
        await asyncio.gather(*pending,return_exceptions=True)
        log('end',counts=dict(cnt))
        await ctx.close()
        out.close()
async def main():
    run=Path(sys.argv[1])
    async with async_playwright() as p:
        b=await getattr(p,sys.argv[2]).launch(headless=True)
        try:await asyncio.gather(*(observe(b,s,run,int(sys.argv[3])) for s in sys.argv[4:]))
        finally:await b.close()
if __name__=='__main__':asyncio.run(main())
