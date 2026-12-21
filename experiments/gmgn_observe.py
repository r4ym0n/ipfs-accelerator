# /**source: 用户要求研究 GMGN 公开新币消息, summary: 隔离临时浏览器只统计公开行情主题和图片域名，不保存原始请求、订阅参数和身份信息**/
import asyncio,hashlib,json,os,re,tempfile,time
from pathlib import Path
from urllib.parse import urlsplit,unquote
from playwright.async_api import async_playwright
from public_pages import CID,MINT,IMAGE,PAGES,ROOT
from collections import Counter
os.umask(0o077)
async def main():
    d=Path(tempfile.mkdtemp(prefix='gmgn-public-',dir=ROOT/'runs'))
    print(d,flush=True)
    async with async_playwright() as pw:
      with open(d/'summary.json','x') as out,open(d/'public.jsonl','x') as hints:
        browser=await pw.firefox.launch(headless=True)
        page=await browser.new_page()
        state=dict(start=time.time())
        ws=Counter();topics=Counter();img=Counter();kinds=Counter()
        def key(u):
            return hashlib.sha256((str(u.hostname)+u.path).encode()).hexdigest()[:32]
        def objects(o):
            if isinstance(o,dict):
                yield o
                for v in o.values():yield from objects(v)
            elif isinstance(o,list):
                for v in o:yield from objects(v)
        def request(req):
            if req.resource_type!='image':return
            u=urlsplit(req.url)
            if u.scheme not in ('http','https'):return
            img[u.hostname]+=1
            for label in ('ipfs','logo','token','image','avatar','webp','png','jpeg','jpg','svg'):
                if label in u.path.lower():kinds['picture/'+label]+=1
            print(json.dumps(dict(at=time.time(),picture=key(u))),file=hints,flush=True)
            for m in set(MINT.findall(unquote(u.path).encode())):
                print(json.dumps(dict(at=time.time(),imgmint=m.decode())),file=hints,flush=True)
            cs=CID.findall(unquote(u.path).encode())
            if cs:print(json.dumps(dict(at=time.time(),image=[c.decode() for c in cs])),file=hints,flush=True)
        async def response(res):
            if res.request.resource_type not in ('xhr','fetch'):return
            u=urlsplit(res.url)
            if not u.hostname or not (u.hostname=='gmgn.ai' or u.hostname.endswith('.gmgn.ai')):return
            if re.search('user|auth|account|wallet|watch|order|private|login|balance|portfolio',u.path,re.I):return
            match=re.search('trenches|new_pairs?|new_creation|meme|launch|hot_searches|rank|market|token_list|pairs',u.path,re.I)
            if not match:
                if res.status==200 and 'json' in res.headers.get('content-type',''):kinds['other_http_json']+=1
                return
            kinds['mime/'+match[0]+'/'+res.headers.get('content-type','').split(';')[0][:35]]+=1
            topic='http/'+match[0].lower()
            kinds[topic+'/'+str(res.status)]+=1
            if res.status!=200 or 'json' not in res.headers.get('content-type',''):return
            try:
                raw=await res.body()
                if len(raw)>6<<20:return
                msg=json.loads(raw)
                if isinstance(msg,dict):record(msg,raw,topic,time.time())
            except Exception as e:kinds[topic+'/'+type(e).__name__]+=1
        def opened(sock):
            host=urlsplit(sock.url).hostname
            if not host or not (host=='gmgn.ai' or host.endswith('.gmgn.ai')):
                kinds['other_socket/'+'.'.join((host or '').split('.')[-2:])]+=1
                return
            ws[host]+=1
            def frame(data,rx):
                t=time.time()
                raw=data.encode() if isinstance(data,str) else data
                side='in' if rx else 'out'
                kinds[side]+=1
                if len(raw)>2<<20:return
                try:msg=json.loads(raw)
                except (ValueError,UnicodeError):
                    kinds[side+'_nonjson']+=1
                    return
                if not isinstance(msg,dict):return
                topic=msg.get('channel')
                if rx and MINT.search(raw):kinds['mint_frames']+=1
                if rx and CID.search(raw):kinds['cid_frames']+=1
                if isinstance(topic,str) and re.fullmatch('[a-z_]{2,42}',topic) and not re.search('auth|account|order|wallet|watch|user|private|login|notify|balance|portfolio',topic):kinds[side+'/channel/'+topic]+=1
                if not isinstance(topic,str) or not re.fullmatch('[a-zA-Z_0-9.-]{2,56}',topic):return
                if re.search('auth|account|order|wallet|watch|user|private|login|notify|balance|portfolio',topic,re.I):return
                if not rx and msg.get('action')=='subscribe' and re.fullmatch('[a-z_]{2,45}',topic):kinds['sub/'+topic]+=1
                if not (rx and MINT.search(raw)) and not re.search('hot_searches|pair|tren|pool|market|price|launch|token|coin|trade|ticker|trend|rank|stat|logo|image|creat|migrat',topic,re.I):return
                action=msg.get('action')
                if not rx and action not in ('subscribe','unsubscribe'):return
                topics[(side if rx else action)+'/'+topic]+=1
                if not rx:return
                record(msg,raw,topic,t)
            sock.on('framereceived',lambda data:frame(data,True))
            sock.on('framesent',lambda data:frame(data,False))
        def record(msg,raw,topic,t):
            cs=set(CID.findall(raw));ms=set(MINT.findall(raw))
            if ms:
                fields=set(re.findall(rb'"([a-zA-Z_]{1,16})"\s*:\s*"https?://',raw))
                for field in fields:kinds['url_field/'+topic+'/'+field.decode()]+=1
            if IMAGE.search(raw):kinds['img_field/'+topic]+=1
            pairs=[]
            for o in objects(msg.get('data',msg)):
                logo=o.get('logo')
                if not isinstance(logo,str) or not logo.startswith('https://'):continue
                u=urlsplit(logo)
                if u.hostname and (u.hostname=='gmgn.ai' or u.hostname.endswith('.gmgn.ai')):kinds['logo/'+u.hostname]+=1
                else:kinds['logo_external']+=1
                for k in ('address','token_address','mint','base_address','token','a'):
                    v=o.get(k)
                    if isinstance(v,str) and MINT.fullmatch(v.encode()):
                        pairs.append([v,key(u)])
                        break
            if cs or ms:print(json.dumps(dict(at=t,topic=topic,pairs=pairs,roots=[c.decode() for c in cs],mints=[m.decode() for m in ms])),file=hints,flush=True)
        page.on('response',response)
        page.on('request',request)
        page.on('websocket',opened)
        try:
            res=await page.goto(PAGES['gmgn'],wait_until='commit',timeout=18000)
            state.update(status=res.status,nav=time.time())
            print('HTTP',res.status,flush=True)
            if res.status==200:
                await page.wait_for_timeout(8000)
                state['view']=dict(trenches=await page.get_by_text('Trenches',exact=True).count(),new=await page.get_by_text('New',exact=True).count(),images=await page.locator('img').count())
                print(state['view'],flush=True)
                links=page.get_by_text('Trenches',exact=True)
                for a in await links.all():
                    if await a.is_visible():
                        await a.click(timeout=4000)
                        state['selected']=time.time()
                        break
                for i in range(40):
                    await page.wait_for_timeout(1000)
                    paths=await page.locator('a[href*="/sol/token/"]').evaluate_all('''/**source: 用户要求研究 GMGN 公开新币消息, summary: 只取可见行情链接的公开代币地址及图片路径，不取请求参数**/
                    els=>els.filter(e=>e.getClientRects().length).map(e=>{
                      const img=e.querySelector('img')
                      const u=img && img.src.startsWith('https://')?new URL(img.src):null
                      return [e.pathname.split('/').pop(),u?u.origin+u.pathname:null]
                    })''')
                    ms=[m for m,url in paths if m and MINT.fullmatch(m.encode())]
                    pairs=[[m,key(urlsplit(url))] for m,url in paths if m in ms and url]
                    if ms:print(json.dumps(dict(at=time.time(),topic='DOM',mints=ms,pairs=pairs,roots=[])),file=hints,flush=True)
                    kinds['dom_sample']+=1
                    kinds['max_links']=max(kinds['max_links'],len(paths))
        except Exception as e:state['error']=type(e).__name__
        finally:
            await browser.close()
            json.dump(dict(**state,end=time.time(),ws=ws,topics=topics,images=img,counts=kinds),out)
if __name__=='__main__':asyncio.run(main())
