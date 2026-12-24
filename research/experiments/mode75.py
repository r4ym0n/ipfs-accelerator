# /**source: 用户要求确认公开页面的 NATS 认证方式, summary: 仅分类 CONNECT 协议字段名及业务帧计数，不保存参数、帧或会话 **/
import json,os,re,collections
from urllib.parse import urlsplit
from pathlib import Path
from playwright.sync_api import sync_playwright
from nats_frames import Reader
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(Path(__file__).resolve().parents[2]/'.browser-cache')
def mode(data):
    # Restrict to protocol key names. No field values are returned.
    if not data.startswith(b'CONNECT '):return None
    keys=set(re.findall(rb'(?:\{|,)\s*"(user|pass|auth_token|jwt|sig|nkey)"\s*:',data.split(b'\r\n',1)[0]))
    return sorted(k.decode() for k in keys)
def main():
    counts=collections.defaultdict(collections.Counter)
    def opened(ws):
        host=urlsplit(ws.url).hostname
        if host not in ('prod-v2.nats.realtime.pump.fun','unified-prod.nats.realtime.pump.fun'):return
        c=counts[host]
        rd=Reader()
        def tx(d):
            raw=d if isinstance(d,bytes) else d.encode()
            m=mode(raw)
            if m is not None:c['CONNECT fields '+','.join(m)]+=1
            if b'SUB homeFeedNew ' in raw:c['home_sub']+=1
        def rx(d):
            try:
                for name,body in rd.feed(d):
                    if name in ('INFO','-ERR','PONG','homeFeedNew'):c[name]+=1
                    if body:c['messages']+=1
            except ValueError:c['decode_error']+=1
        ws.on('framesent',tx)
        ws.on('framereceived',rx)
    with sync_playwright() as pw:
        b=pw.chromium.launch()
        try:
            p=b.new_page()
            p.on('websocket',opened)
            r=p.goto('https://pump.fun/coin/HAcCiXUyRs4ygH6cEJSGbGkuh3pV1BEU6ud5wVVQKmXL',wait_until='domcontentloaded',timeout=25000)
            if r and r.status==200:p.wait_for_timeout(18000)
            print(json.dumps(dict(status=r.status if r else None,counts=counts)))
        except Exception as e:print(type(e).__name__)
        finally:b.close()
if __name__=='__main__':main()
