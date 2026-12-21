"""One bounded NATS WebSocket session. No browser, cookies or credentials on disk."""
import argparse,asyncio,json,os,time,re,sys
from collections import Counter
from websockets.asyncio.client import connect
from nats_frames import Reader,parse
from nats_fields import MINT,CID,flags
HOSTS={'prod-v2':'PUMP_V2','unified-prod':'PUMP_UNIFIED'}
TOPICS=('homeFeedNew','advancedNewCoinCreated','coinImageUpdated.>')

class FixedEndpoint(connect):
    def process_redirect(self,exc):
        return exc

def candidate(subject,body):
    try:d=parse(body)
    except ValueError:return None
    mint=d.get('mint') or (subject.partition('.')[2] if subject.startswith('coinImageUpdated.') else None)
    ref=d.get('image') or d.get('imageUri') or d.get('image_uri')
    if not isinstance(mint,str) or not MINT.fullmatch(mint) or not isinstance(ref,str):return
    m=re.fullmatch(r'(?:ipfs://|https://[^/?#]+/ipfs/)?([A-Za-z0-9]+)(?:[?#].*)?',ref)
    if m and CID.fullmatch(m[1]):return {'mint':mint,'image':m[1]}

async def session(ws,topic,seconds,auth,stats,emit):
    rd=Reader()
    phase='info'
    deadline=time.monotonic()+6
    while True:
        wait=deadline-time.monotonic()
        if wait<=0:
            if phase=='live':return
            raise TimeoutError
        try:raw=await asyncio.wait_for(ws.recv(),wait)
        except asyncio.TimeoutError:
            if phase=='live':return
            raise
        received=time.time()
        for sub,body in rd.feed(raw):
            if sub=='-ERR':
                stats['rejected_at']=phase
                return
            if sub=='PING':
                await ws.send(b'PONG\r\n')
            elif sub=='INFO' and phase=='info':
                stats['info']=1
                if not topic:return
                opts=dict(verbose=False,pedantic=False,protocol=1,lang='python',version='1',headers=True)
                opts.update(auth())
                await ws.send(b'CONNECT '+json.dumps(opts,separators=(',',':')).encode()+b'\r\nPING\r\n')
                phase='connect'
                deadline=time.monotonic()+6
            elif sub=='PONG' and phase=='connect':
                stats['connect_pong']=1
                await ws.send(b'SUB '+topic.encode()+b' 1\r\nPING\r\n')
                phase='sub'
                deadline=time.monotonic()+6
            elif sub=='PONG' and phase=='sub':
                stats['sub_pong']=1
                phase='live'
                deadline=time.monotonic()+seconds
            elif body and phase in ('sub','live'):
                if not (sub==topic or (topic=='coinImageUpdated.>' and sub.startswith('coinImageUpdated.'))):continue
                stats['messages']+=1
                try:
                    for key in flags(parse(body)):stats['field_'+key]+=1
                except ValueError:stats['unparsed']+=1
                c=candidate(sub,body)
                if c:
                    stats['candidates']+=1
                    emit(dict(kind='unverified_candidate',received=received,**c))

async def run(a):
    prefix=HOSTS[a.endpoint]
    def auth():return dict(user=os.environ[prefix+'_USER'], **{'pass':os.environ[prefix+'_PASS']})
    if a.topic and not all(os.environ.get(prefix+k) for k in ('_USER','_PASS')):
        print(json.dumps(dict(status='no_endpoint_authorization',endpoint=a.endpoint)))
        return 2
    s=Counter()
    start=time.monotonic()
    try:
        url='wss://'+a.endpoint+'.nats.realtime.pump.fun/'
        async with FixedEndpoint(url,subprotocols=['nats'],open_timeout=8,close_timeout=1,max_size=8<<20,ping_interval=None,proxy=None) as ws:
            await session(ws,a.topic,a.seconds,auth,s,lambda x:print(json.dumps(x),flush=True))
    except Exception as e:s['error_type']=type(e).__name__
    print(json.dumps(dict(endpoint=a.endpoint,topic=a.topic,elapsed_ms=round(1000*(time.monotonic()-start)),**s)))
    return int(bool(s.get('error_type') or s.get('rejected_at') or not s.get('info') or (a.topic and not s.get('sub_pong'))))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('endpoint',choices=HOSTS)
    p.add_argument('--topic',choices=TOPICS)
    p.add_argument('--seconds',type=int,default=60)
    a=p.parse_args()
    if not 1<=a.seconds<=600:p.error('duration must be 1..600 seconds')
    sys.exit(asyncio.run(run(a)))
