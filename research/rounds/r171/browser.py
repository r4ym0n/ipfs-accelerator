# /**source: 用户要求分析浏览器中的创建事件，summary: 只观察公开页面收到的代币和图片映射，不保存原始请求或帧**/
import asyncio,collections,hashlib,json,os,re,sys,time
from urllib.parse import urlsplit
from playwright.async_api import async_playwright

def log(**row):
    print(json.dumps(row),flush=True)

def walk(x,depth=0):
    if depth>10:return
    if isinstance(x,dict):
        yield x
        for v in x.values():yield from walk(v,depth+1)
    elif isinstance(x,list):
        for v in x:yield from walk(v,depth+1)

async def page_run(browser,site,url,seconds):
    page=await browser.new_page()
    events=collections.Counter()
    seen=set()
    def process(raw,via,at):
        if len(raw)>3000000:return
        events[via]+=1
        try:obj=json.loads(raw)
        except Exception:return
        for row in walk(obj):
            address=str(row.get('tokenAddress') or row.get('address') or row.get('token')).lower()
            if not re.fullmatch('0x[0-9a-f]{40}',address):continue
            ref=next((row[k] for k in ('img','imgUrl','image','imageUrl','logo') if isinstance(row.get(k),str) and row[k]),None)
            if not ref:continue
            ref=ref.split('?')[0].removeprefix('https://static.four.meme').removeprefix('ipfs://')
            key=(via,address,hashlib.sha256(ref.encode()).hexdigest())
            if key not in seen:
                seen.add(key)
                log(site=site,via=via,token=address,digest=key[-1],at=at)
    async def resp(r):
        if r.request.resource_type not in ('xhr','fetch'):return
        if r.status in (401,403,429):events[str(r.status)]+=1
        if r.status!=200 or 'json' not in r.headers.get('content-type',''):return
        host=urlsplit(r.url).hostname or ''
        if not any(host==s or host.endswith('.'+s) for s in ('four.meme','flap.sh','taxed.fun')):return
        try:
            if int(r.headers.get('content-length',0))>3000000:return
            b=await r.body()
            process(b,'http',time.time())
        except Exception:pass
    def opened(ws):
        events['connections']+=1
        ws.on('framereceived',lambda raw:process(raw,'ws',time.time()))
    page.on('websocket',opened)
    page.on('response',resp)
    try:
        r=await page.goto(url,wait_until='domcontentloaded',timeout=30000)
        log(site=site,status=r.status,at=time.time())
        if r.status==200:await asyncio.sleep(seconds)
    except Exception as e:log(site=site,error=type(e).__name__)
    finally:
        log(site=site,events=events,bindings=len(seen),at=time.time())
        await page.close()

async def main():
    async with async_playwright() as pw:
        browser=await pw.chromium.launch(headless=True)
        await asyncio.gather(page_run(browser,'four','https://four.meme/zh-TW/advanced',int(sys.argv[1])),
                             page_run(browser,'flap','https://flap.sh/board',int(sys.argv[1])))
        await browser.close()
asyncio.run(main())
