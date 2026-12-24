# /**source: 用户要求继续 GMGN 和 Axiom 研究, summary: 核对新币页可见列、图片和公开行情订阅类型，不保存消息正文或认证信息**/
from public_pages import *
import tempfile
os.umask(0o077)
async def check(browser,site,d):
    p=await browser.new_page(viewport={'width':1580,'height':960})
    c=collections.Counter()
    def sock(s):
        h=urlsplit(s.url).hostname or ''
        if not h.endswith(('.axiom.trade','.gmgn.ai')):return
        c[h]+=1
        def observe(raw):
            try:m=json.loads(raw)
            except Exception:
                c['binary_or_nonjson']+=1
                return
            if isinstance(m,dict):
                for k in ['channel','room','type','event','topic']:
                    v=m.get(k)
                    if isinstance(v,str) and re.fullmatch('[a-zA-Z_-]{2,50}',v) and re.search('pair|token|market|launch|new|hot_search|pulse|trenches',v,re.I) and not re.search('user|auth|wallet|private|account|order',v,re.I):c[k+'/'+v]+=1
        s.on('framereceived',observe)
    p.on('websocket',sock)
    p.on('worker',lambda w:c.update(['workers']))
    try:
        r=await p.goto(PAGES[site],wait_until='commit',timeout=18000)
        c['status']=r.status
        print(site,r.status,flush=True)
        if r.status!=200:return
        for i in range(2):
            await p.wait_for_timeout(12500)
            x=await p.evaluate("""/**source: 用户要求观察公开新币页, summary: 仅统计可见列、图片来源和公开代币链接的布局**/
            ()=>{const a={},add=k=>a[k]=(a[k]||0)+1
            for(const e of document.querySelectorAll('img')){
              const r=e.getBoundingClientRect()
              if(r.x<0||r.x>1500||r.y<90||r.y>950||r.width<26||r.height<26)continue
              const u=new URL(e.src||location.href)
              const h=u.hostname.endsWith('gmgn.ai')||u.hostname.endsWith('axiom.trade')?u.hostname:'other'
              add(h+' '+Math.floor(r.x/500)+' '+Math.round(r.width)+' '+(e.closest('a')?'link':'no-link'))
              if(/[a-zA-Z0-9]{32,44}/.test(u.pathname))add('long-path')
            }
            for(const e of document.querySelectorAll('div,span,button,h2,h3')){
              if(e.children.length||!e.getClientRects().length)continue
              const t=e.innerText.trim()
              if(/^(New|New Pairs|New Creations|Pulse|Trenches|Migrated|Final Stretch|Log In|Sign Up|Just a moment|Completing)$/i.test(t))add(t+' '+Math.round(e.getBoundingClientRect().x))
            }
            return a}""")
            print(site,i,x,flush=True)
    except Exception as e:c[type(e).__name__]+=1
    finally:
        await p.close()
        (d/(site+'.json')).write_text(json.dumps(c))
async def main():
    d=Path(tempfile.mkdtemp(prefix='markets-',dir=ROOT/'runs'))
    print(d,flush=True)
    async with async_playwright() as pw:
        b=await pw.firefox.launch()
        await asyncio.gather(*(check(b,s,d) for s in ['gmgn','axiom']))
        await b.close()
if __name__=='__main__':asyncio.run(main())
