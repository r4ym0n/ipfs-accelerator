"""HK public PumpPortal vs processed and existing PumpDev. No second PumpDev client."""
import asyncio,json,os,re,sys,time,sqlite3,statistics as st,tempfile
from collections import Counter
import chain,reader as ws_user,websockets
def inspect(d):
    images=set()
    other=set()
    image_fields=set()
    def walk(v,path='',depth=0):
        if depth>10:return
        if isinstance(v,dict):
            for k,x in v.items():
                key=k if re.fullmatch('[A-Za-z_]{1,40}',k) else '_'
                walk(x,path+'.'+key,depth+1)
        elif isinstance(v,list):
            for x in v:walk(x,path+'[]',depth+1)
        elif isinstance(v,str) and len(v)<4096:
            is_image=bool(re.search('image|logo|thumbnail|icon|picture',path,re.I))
            if is_image:image_fields.add(path)
            c=ws_user.root(v)
            if c:(images if is_image else other).add(c)
    walk(d)
    return dict(images=sorted(images),other=sorted(other),fields=sorted(image_fields))

async def feed(name,url,log):
    try:
        async with websockets.connect(url,open_timeout=8,max_size=2<<20) as ws:
            await ws.send(json.dumps({'method':'subscribeNewToken'}))
            log(kind='connected',source=name)
            async for raw in ws:
                t=time.time()
                d=json.loads(raw)
                if not isinstance(d,dict):continue
                event=d['data'] if isinstance(d.get('data'),dict) else d
                mint=event.get('mint') or event.get('token')
                if event.get('txType') not in (None,'create') or not isinstance(mint,str):continue
                if not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',mint):continue
                log(kind='ws',source=name,t0=t,token=mint,meta=ws_user.root(event.get('uri') or event.get('metadataUri')),**inspect(d))
        log(kind='closed',source=name)
    except Exception as e:log(kind='error',source=name,error=type(e).__name__)

async def main():
    os.umask(0o077)
    events=[]
    def log(**x):events.append(x)
    def emit(**x):
        if 'token' in x:log(kind='chain',**x)
        else:log(kind='sub',**x)
    chain.emit=emit
    task=asyncio.create_task(feed('PumpPortal','wss://pumpportal.fun/api/data',log))
    try:
        await asyncio.sleep(3)
        await chain.run(80,'api.mainnet.solana.com')
        await asyncio.sleep(8)
    finally:
        task.cancel()
        await asyncio.gather(task,return_exceptions=True)
    print(Counter(x['kind'] for x in events))
    print('errors',[x.get('error') for x in events if x['kind']=='error'])
    portal={};users={}
    for x in events:
        if x['kind']=='ws':portal.setdefault(x['token'],x)
        if x['kind']=='chain':users.setdefault(x['token'],x)
    print('unique portal',len(portal),'all chain',len(users),'any mint matches',len(users.keys()&portal.keys()),'image fields',sum(bool(r['fields']) for r in portal.values()),'image roots',sum(bool(r['images']) for r in portal.values()))
    db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro',uri=True)
    rows=[]
    for k,x in users.items():
        if not x['meta']:continue
        a=portal.get(k)
        b=db.execute("""select s.first_ms,t.cid,t.status,t.ready_ms from token_sources s join tokens t using(token_key) where t.token_key=? and t.token=? and t.meta_cid=? and s.first_source='pumpdev'""",('solana:'+k.lower(),k,x['meta'])).fetchone()
        t=x['t0']*1000
        rows.append(dict(token=k,cid=x['meta'],portal=round(t-a['t0']*1000,2) if a and a['meta']==x['meta'] else None,dev=round(t-b[0],2) if b else None,ready=round(t-b[0]-b[3],2) if b and b[2]=='ok' and b[3]!=None else None,img_match=bool(a and b and b[1] and b[1] in a['images'])))
    print('eligible',len(rows),'image matches',sum(x['img_match'] for x in rows))
    for name in ('dev','portal','ready'):
        xs=[r[name] for r in rows if r[name]!=None]
        print(name,len(xs),[sum(x>n for x in xs) for n in (0,100,200,350)],round(st.median(xs),2) if xs else None)
    both=[x['portal']-x['dev'] for x in rows if None not in (x['portal'],x['dev'])]
    print('matched,portal earlier,median lead',len(both),sum(t>0 for t in both),st.median(both) if both else None)
    with tempfile.NamedTemporaryFile(mode='w',dir='.',prefix='sources-',suffix='.json',delete=False) as f:
        json.dump(rows,f)
        print(f.name)
if __name__=='__main__':asyncio.run(main())
