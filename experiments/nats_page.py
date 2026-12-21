# /**source: 用户提供的 Pump.fun 历史研究, summary: 在临时浏览器观察公开页面收到的 NATS 消息，仅记录计数及公开 CID**/
import collections,json,os,re,sys,time,tempfile
from pathlib import Path
from urllib.parse import urlsplit
from playwright.sync_api import sync_playwright
from nats_frames import Reader,parse
from nats_fields import flags,market_mints
ROOT=Path(__file__).resolve().parents[1]
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(ROOT/'.browser-cache')
os.umask(0o077)

def observe(page,which,seconds,log):
    counts=collections.Counter()
    def opened(ws):
        host=urlsplit(ws.url).hostname or ''
        if not (host in ('pump.fun','padre.gg') or host.endswith(('.pump.fun','.padre.gg'))):return
        log(kind='socket',page=which,host=host)
        reader=Reader()
        def rx(data):
            t=time.time()
            counts['frames']+=1
            counts[host+'/frames']+=1
            raw=data if isinstance(data,bytes) else data.encode()
            if host=='stream-web.pump.fun':
                roots=set(re.findall(rb'(?:/ipfs/|ipfs://)(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{50,100})',raw))
                if roots:log(kind='stream',t0=t,roots=sorted(c.decode() for c in roots),page_mint=which.startswith('coin/') and which[5:].encode() in raw)
            for marker in [b'advancedNewCoinCreated',b'coinImageUpdated',b'/ipfs/',b'ipfs://',b'"image"',b'"mint"']:
                if marker in raw:counts[host+'/'+marker.decode()]+=1
            if 'nats' not in host:
                sample=data if isinstance(data,bytes) else data.encode()
                counts['binary' if isinstance(data,bytes) else 'text']+=1
                for key in (b'advancedNewCoinCreated',b'coinImageUpdated',b'/ipfs/',b'ipfs://',b'"image"',b'"mint"'):
                    if key in sample:counts[key.decode()]+=1
                if not sample.startswith(b'INFO ') and not getattr(reader,'nats',False):return
                reader.nats=True
            try:
                for subject,body in reader.feed(data):
                    name=subject.split('.')[0]
                    if name=='INFO':counts[host+'/INFO']+=1
                    if body:
                        counts[host+'/messages']+=1
                        if re.fullmatch('[A-Za-z_-]{2,36}',name) and re.search('coin|image|trade|mint|token|launch|new',name,re.I):
                            counts[host+'/family/'+name]+=1
                        if re.search(rb'Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{50,100}',body):
                            counts[host+'/cid_candidate']+=1
                    if name in ('homeFeedNew','coinImageUpdated','advancedNewCoinCreated'):
                        try:
                            decoded=json.loads(body)
                            if isinstance(decoded,str):decoded=json.loads(decoded)
                            if '--match-mint' in sys.argv:
                                for mint in set(market_mints(decoded)):
                                    log(kind='observed_mint',source=name,t0=t,token=mint)
                            counts['shape/'+type(decoded).__name__]+=1
                            for field in flags(decoded):counts['recursive/'+name+'/'+field]+=1
                        except ValueError:counts['unsupported_json']+=1
                    if name=='homeFeedNew':
                        try:
                            obj=parse(body)
                            counts['home_json']+=1
                            for key in ('image','image_uri','imageUri','mint','metadata_uri','metadataUri','coin','data'):
                                if key in obj:counts['field/'+key]+=1
                        except (ValueError,UnicodeError):counts['home_nonjson']+=1
                    if name not in ('coinImageUpdated','advancedNewCoinCreated'):
                        counts[name if name in ('INFO','-ERR','PING','PONG') else 'other']+=1
                        continue
                    counts[name]+=1
                    d=parse(body)
                    mint=d.get('mint') or subject.partition('.')[2]
                    ref=d.get('image')
                    root=''
                    if isinstance(ref,str):
                        match=re.search(r'(?:^|ipfs://|/ipfs/)(Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{50,100})(?:[?#]|$)',ref)
                        if match:root=match[1]
                    if isinstance(mint,str) and re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',mint):
                        log(kind='hint',source=name,t0=t,token=mint,image=root)
            except Exception:
                counts['decode_error']+=1
        def sent(data):
            if 'nats' not in host:return
            raw=data if isinstance(data,bytes) else data.encode()
            for topic in re.findall(rb'(?:^|\r\n)SUB (homeFeedNew|advancedNewCoinCreated|coinImageUpdated)(?=\.| )',raw):
                counts['observed_sub/'+topic.decode()]+=1
        ws.on('framesent',sent)
        ws.on('framereceived',rx)
        ws.on('socketerror',lambda _:counts.update(['socket_error']))
    page.on('websocket',opened)
    try:
        r=page.goto('https://pump.fun/'+which,wait_until='domcontentloaded',timeout=30000)
        log(kind='navigation',page=which,status=r.status if r else None,host=urlsplit(page.url).hostname,redirected=bool(r and r.request.redirected_from))
        if r and r.status==200:
            page.wait_for_timeout(seconds*1000)
    except Exception as e:log(kind='error',error=type(e).__name__)
    finally:log(kind='counts',page=which,counts=dict(counts))

def main():
    run=Path(tempfile.mkdtemp(dir=ROOT/'runs',prefix='nats-page-'))
    print(run,flush=True)
    with open(run/'events.jsonl','x') as out,sync_playwright() as pw:
        def log(**r):print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
        b=pw.chromium.launch(headless=True)
        try:
            page=b.new_page()
            observe(page,sys.argv[1] if len(sys.argv)>1 else '',int(sys.argv[2]) if len(sys.argv)>2 else 12,log)
        finally:b.close()
if __name__=='__main__':main()
