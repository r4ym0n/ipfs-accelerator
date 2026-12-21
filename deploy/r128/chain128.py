"""Read Solana processed log notifications; only retain mint, CID and timing for CreateEvent."""
import asyncio,base64,hashlib,json,re,sys,time,websockets
from service import f
B58=f.B58_ALPHABET
def binary(c):
    if not f.decode_cid(c):raise ValueError
def parse(url):
    if url.startswith(('ipfs://https://','ipfs://ipfs://')):url=url[7:]
    if url.startswith(('Qm','baf')):url='ipfs://'+url
    m=re.fullmatch(r'(?:ipfs://|https?://[^/]+/ipfs/)(Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{20,180})(/[^?#]*)?(?:[?#].*)?',url)
    return (m[1],m[2] or '') if m else ('','')

PROGRAM='6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P'
CREATE=hashlib.sha256(b'event:CreateEvent').digest()[:8]
def decode(raw,include_http=False):
    if raw[:8]!=CREATE:return
    pos=8
    for _ in range(3):
        n=int.from_bytes(raw[pos:pos+4],'little')
        pos+=4
        if n>4096 or pos+n>len(raw):return
        field=raw[pos:pos+n];pos+=n
    if pos+128>len(raw):return
    mint=raw[pos:pos+32];num=int.from_bytes(mint,'big')
    key=''
    while num:num,i=divmod(num,58);key=B58[i]+key
    key='1'*(32-len(mint.lstrip(b'\0')))+key
    full=field.decode('utf8')
    if not full:shape='zero_length'
    elif full.startswith('?'):shape='query_only'
    else:shape='present'
    uri=full.split('?')[0]
    c,path=parse(uri)
    category='root'
    if c and not path:
        try:binary(c)
        except (ValueError, OverflowError):
            category='unsupported_cid'
            c=''
    else:
        category=('ipfs_path' if path else 'empty' if not uri else 'http' if uri.startswith(('https://','http://'))
                  else 'other')
        c=''
    event=dict(uri_shape=shape,token=key,meta=c,uri_kind=category,uri_hash=hashlib.sha256(uri.encode()).hexdigest())
    if include_http and category=='http':event['ref']=full
    return event
def emit(**x):print(json.dumps(x),flush=True)
async def run(sec,host,*,include_http=False):
    async with websockets.connect('wss://'+host,open_timeout=6,max_size=1048576) as ws:
        await ws.send(json.dumps(dict(jsonrpc='2.0',id=1,method='logsSubscribe',params=[dict(mentions=[PROGRAM]),dict(commitment='processed')])))
        ack=json.loads(await asyncio.wait_for(ws.recv(),8))
        if 'result' not in ack:raise ValueError('subscription')
        emit(start=time.time(),host=host)
        end=time.monotonic()+sec;cnt=0;bad=0
        while time.monotonic()<end:
            try:line=await asyncio.wait_for(ws.recv(),end-time.monotonic())
            except asyncio.TimeoutError:break
            t=time.time()
            res=json.loads(line)['params']['result']
            v=res['value'];cnt+=1
            if v.get('err') is not None:continue
            stack=[]
            for l in v['logs'] or []:
                if l.startswith('Program ') and ' invoke [' in l:stack.append(l.split()[1])
                elif stack and (l=='Program '+stack[-1]+' success' or l.startswith('Program '+stack[-1]+' failed:')):stack.pop()
                elif stack and stack[-1]==PROGRAM and l.startswith('Program data: '):
                    try:d=decode(base64.b64decode(l[14:],validate=True),include_http)
                    except ValueError:bad+=1;continue
                    if d:emit(t0=t,tx=v['signature'],slot=res['context']['slot'],**d)
        emit(end=time.time(),count=cnt,invalid=bad)
if __name__=='__main__':asyncio.run(run(int(sys.argv[1]),'api.mainnet.solana.com'))
