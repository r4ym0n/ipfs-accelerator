# /**source: 用户要求在 VM 验证 Pump.fun 新币图片, summary: 观察公开页面增量行情，仅输出候选地址、CID、时间和汇总**/
import time,sys,os,re,json,collections
from pathlib import Path
from urllib.parse import urlsplit
ROOT=Path(__file__).resolve().parents[1]
M=re.compile(rb'\x12([\x20-\x2c])([1-9A-HJ-NP-Za-km-z]{32,44})')
C=re.compile(rb'/ipfs/(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})')
def extract(raw):
    if len(raw)>16384:return set(),set()
    m={s[:n[0]].decode() for n,s in M.findall(raw) if len(s)>=n[0]}
    return m,{c.decode() for c in C.findall(raw)}
def main():
    os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(ROOT/'.browser-cache')
    from playwright.sync_api import sync_playwright
    def emit(**v):print(json.dumps(dict(at=time.time(),**v)),flush=True)
    count=collections.Counter()
    with sync_playwright() as pw:
        b=pw.chromium.launch(headless=True)
        p=b.new_page()
        def opened(s):
            if urlsplit(s.url).hostname!='stream-web.pump.fun':return
            emit(kind='opened')
            first=True
            def frame(d):
                nonlocal first
                t=time.time()
                count['frames']+=1
                raw=d if isinstance(d,bytes) else d.encode()
                if first or len(raw)>16384:
                    first=False
                    count['excluded']+=1
                    return
                ms,cs=extract(raw)
                if not cs:return
                count['cid']+=1
                count['mints_'+str(len(ms))]+=1
                if len(cs)==len(ms)==1:
                    emit(kind='candidate',t=t,token=next(iter(ms)),image=next(iter(cs)))
            s.on('framereceived',frame)
        p.on('websocket',opened)
        try:
            r=p.goto('https://pump.fun/explore',wait_until='commit',timeout=20000)
            emit(kind='navigation',status=r.status)
            if r.status==200:p.wait_for_timeout(int(sys.argv[1])*1000)
        except Exception as e:emit(kind='error',error=type(e).__name__)
        finally:
            emit(kind='summary',counts=dict(count))
            b.close()
if __name__=='__main__':main()
