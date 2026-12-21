# /**source: 用户要求定位 GMGN 新币来源, summary: 采样公开 New 列图标、地址和取图时间，不保存原文或参数**/
from public_pages import *
import tempfile
os.umask(0o077)
def key(s):return hashlib.sha256(s.encode()).hexdigest()[:32]
async def main():
    d=Path(tempfile.mkdtemp(prefix='column-',dir=ROOT/'runs'))
    print(d,flush=True)
    async with async_playwright() as pw:
        b=await pw.firefox.launch()
        p=await b.new_page(viewport={'width':1580,'height':960})
        c=collections.Counter()
        seen=set()
        with (d/'rows.jsonl').open('x') as f:
            def log(**r):print(json.dumps(dict(at=time.time(),**r)),file=f,flush=True)
            def req(r):
                if r.resource_type!='image':return
                u=urlsplit(r.url)
                if u.hostname=='gmgn.ai':log(pic=key(u.path),address=[key(v) for v in re.findall(r'\b[1-9A-HJ-NP-Za-km-z]{32,44}\b',u.path)])
            async def response(res):
                if res.request.resource_type!='image' or res.status!=200:return
                u=urlsplit(res.url)
                if u.hostname!='gmgn.ai':return
                mime=res.headers.get('content-type','').split(';')[0]
                if mime not in ['image/webp','image/jpeg','image/png','image/gif','image/avif']:return
                try:
                    if int(res.headers.get('content-length','0'))>4000000:return
                    data=await res.body()
                    if data:log(body=key(u.path),mime=mime,sha=hashlib.sha256(data).hexdigest())
                except Exception:c['body_error']+=1
            p.on('response',response)
            p.on('request',req)
            try:
                r=await p.goto(PAGES['gmgn'],wait_until='commit')
                c['status']=r.status
                if r.status!=200:return
                await p.get_by_text('New',exact=True).first.wait_for(timeout=18000)
                log(begin=True)
                fast='--render' in sys.argv
                c['render']=fast
                end=time.time()+(82 if fast else 62)
                while time.time()<end:
                    script=r"""/**source: 用户要求研究 GMGN, summary: 取第一列图标路径及同一行展示的公开代币地址**/
                    ()=>{const out=[]
                    for(const e of document.images){
                      let r=e.getBoundingClientRect()
                      if(r.width<62||r.width>70||r.x<240||r.x>450||r.y<100||r.y>940||!e.src.startsWith('https://gmgn.ai/'))continue
                      let row=e
                      while(row.parentElement&&row.parentElement.getBoundingClientRect().height<150)row=row.parentElement
                      let path=new URL(e.src).pathname
                      let text=row.innerText||''
                      let links=Array.from(row.querySelectorAll('a[href]'),a=>a.pathname).join(' ')
                      let full=(text+' '+links+' '+path).match(/\b[1-9A-HJ-NP-Za-km-z]{32,44}\b/g)||[]
                      let short=text.match(/[1-9A-HJ-NP-Za-km-z]{3,8}(?:\.{2,}|…)[1-9A-HJ-NP-Za-km-z]{3,8}/g)||[]
                      out.push([path,full,short,!!e.naturalWidth,(links.match(/\b[1-9A-HJ-NP-Za-km-z]{32,44}\b/g)||[]),(text.match(/\b[1-9A-HJ-NP-Za-km-z]{32,44}\b/g)||[])])
                    }return out}"""
                    if fast:
                        script=r"""/**source: 用户要求推进 GMGN P0, summary: 在公开页面渲染变动时观察新币行，不存页面正文**/
                        async ()=>{const read="""+script+"""
                          return await new Promise(resolve=>{
                            let pending=false
                            function finish(){obs.disconnect(); clearTimeout(timer);resolve(read())}
                            const obs=new MutationObserver(ms=>{
                              if(!pending && ms.some(m=>m.type==='attributes'||m.addedNodes.length)){
                                pending=true;requestAnimationFrame(finish)
                              }
                            })
                            obs.observe(document.body,{childList:true,subtree:true,attributes:true,attributeFilter:['href','src']})
                            const timer=setTimeout(finish,120)
                          })
                        }"""
                    a=await p.evaluate(script)
                    c['polls']+=1
                    c['max']=max(c['max'],len(a))
                    for path,full,short,loaded,links,text in a:
                        h=key(path)
                        if (h,loaded,tuple(links)) in seen:continue
                        seen.add((h,loaded,tuple(links)))
                        log(row=h,links=[key(v) for v in links],text=[key(v) for v in text],full=[key(v) for v in full],short=short,loaded=loaded,cid=bool(CID.search(path.encode())))
                    if not fast:await p.wait_for_timeout(180)
                log(end=True)
            except Exception as e:c[type(e).__name__]+=1
            finally:
                await b.close()
                (d/'summary.json').write_text(json.dumps(c))
asyncio.run(main())
