"""Compare documented lookups per BSC creation. Only public image digests retained."""
import asyncio,concurrent.futures as cf,time,json,re,sys,hashlib,http.client,threading
import websockets
from pooled import acquire,release
from live import log,fetch,PORTAL,TOPIC,FILE,cid
VARIANT=sys.argv[2] if __name__=='__main__' and len(sys.argv)>2 else 'control'
PREFETCH=VARIANT in ('early','fast','reuse')
REUSE=VARIANT=='reuse'
FOUR='0x5c952063c7fc8610ffdb798152d69f0b9550762b'
FT='0x396d5e902b675b032348d3d2e9517ee8f0c4a926603fbc075d3d282ff00cad20'
BLOCK=threading.Event()
def digest(s):return hashlib.sha256(s.encode()).hexdigest()
def clues(d):
    return dict(cid_count=len(re.findall(rb'Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56}',d)),cdn=b'static.four.meme/' in d,logo_ext=bool(re.search(rb'\.(png|jpg|jpeg|webp|gif)',d,re.I)))

def lookup(t,token,rid,mode):
    row={'mode':mode}
    if BLOCK.is_set():return dict(mode=mode,skip=True),None
    c=acquire('four.meme') if REUSE else http.client.HTTPSConnection('four.meme',timeout=5)
    row['reuse']=c.sock is not None
    reusable=False
    try:
        suffix='getById?id='+str(rid) if mode=='id' else 'get/v2?address='+token
        c.request('GET','/meme-api/v1/private/token/'+suffix,headers={'User-Agent':'ipfs-accelerator-lab/0.2'})
        r=c.getresponse()
        row['status']=r.status
        if r.status in (401,403,429):BLOCK.set()
        if r.status!=200:return row,None
        obj=json.loads(r.read(524288)).get('data')
        reusable=not r.length
        if not isinstance(obj,dict):return row,None
        addr=str(obj.get('address') or obj.get('tokenAddress') or '').lower()
        row.update(bound=addr==token,address_present=bool(addr),id_match=str(obj.get('id'))==str(rid))
        ref=str(obj.get('image') or obj.get('imgUrl') or obj.get('img') or '').split('?')[0].removeprefix('https://static.four.meme')
        if not re.fullmatch('/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*',ref) or '..' in ref:return row,None
        row.update(digest=digest(ref),ms=round((time.monotonic()-t)*1000))
        return row,ref if addr==token or (PREFETCH and mode=='id' and not addr) else None
    except Exception as e:row['error']=type(e).__name__;return row,None
    finally:
        if REUSE and reusable:release('four.meme',c)
        else:c.close()

gate=threading.Lock()
images={}
def prefetch(t,path):
    with gate:
        job=images.get(path)
        if not job:images[path]=cf.Future()
    if job:
        result=job.result()
        if result.get('done'):
            dt=round((time.monotonic()-t)*1000,2)
            return [dict(done=dt,shared=True,n=result['n'],sha=result['sha'])]
        return [dict(error='shared')]
    try:
        result=fetch(t,'static.four.meme',path,'full','',acquire,release)[0]
        images[path].set_result(result)
        return [result]
    except Exception as e:
        images[path].set_exception(e)
        raise
def measure(t,token,site,ref,tx):
    out=dict(token=token,site=site)
    try:
        if site=='four':
            with cf.ThreadPoolExecutor(3) as workers:
                fut=[workers.submit(lookup,t,token,ref,mode) for mode in (('id',) if REUSE else ('id','addr'))]
                image=None
                for f in cf.as_completed(fut):
                    row,path=f.result()
                    out[row['mode']]=row
                    if path and not image and (row['bound'] or row['id_match']):
                        out.update(ready=row['ms'],digest=row['digest'])
                        image=workers.submit(prefetch,t,path) if REUSE else workers.submit(fetch,t,'static.four.meme',path,'full','')
                if image:out['full']=image.result()[0]
            if PREFETCH and not REUSE and not BLOCK.is_set():
                time.sleep(max(0,(1 if VARIANT=='fast' else 2)-(time.monotonic()-t)))
                out['confirm']=lookup(t,token,ref,'addr')[0]
                if not out['confirm'].get('bound') and not BLOCK.is_set():
                    time.sleep(max(0,(5 if VARIANT=='fast' else 7)-(time.monotonic()-t)))
                    out['later']=lookup(t,token,ref,'id')[0]
        elif re.fullmatch('baf[a-z2-7]{56}|Qm[1-9A-HJ-NP-Za-km-z]{44}',ref):
            x,c,_=fetch(t,FILE,'/ipfs/'+ref,'meta',ref)
            out['meta']=x
            if c:
                out.update(ready=x['done'],digest=digest(c))
                out['full']=fetch(t,FILE,'/ipfs/'+c,'full',c)[0]
        con=http.client.HTTPSConnection('bsc-rpc.publicnode.com',timeout=6)
        try:
            con.request('POST','/',json.dumps(dict(jsonrpc='2.0',method='eth_getTransactionByHash',params=[tx],id=1)),{'Content-Type':'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
            r=con.getresponse()
            if r.status==200:
                data=bytes.fromhex(json.loads(r.read(1<<20))['result']['input'][2:])
                out['input']=clues(data)
        finally:con.close()
    except Exception as e:out['error']=type(e).__name__
    finally:log(out)

async def main(pool):
    seen=set()
    async with websockets.connect('wss://bsc-rpc.publicnode.com',open_timeout=10) as ws:
        async def call(i,m,p):
            await ws.send(json.dumps(dict(jsonrpc='2.0',id=i,method=m,params=p)))
            return json.loads(await asyncio.wait_for(ws.recv(),10))['result']
        if int(await call(1,'eth_chainId',[]),16)!=56:raise ValueError()
        sub=await call(2,'eth_subscribe',['logs',dict(address=FOUR,topics=[FT]) if PREFETCH else dict(address=[FOUR,PORTAL],topics=[[FT,TOPIC]])])
        end=time.monotonic()+int(sys.argv[1])
        log(dict(start=time.time()))
        while time.monotonic()<end and len(seen)<{'early':16,'fast':10,'reuse':10}.get(VARIANT,50):
            try:raw=await asyncio.wait_for(ws.recv(),end-time.monotonic())
            except asyncio.TimeoutError:break
            t=time.monotonic()
            at=time.time()
            p=json.loads(raw).get('params',{})
            if p.get('subscription')!=sub:continue
            e=p['result']
            if e.get('removed'):continue
            d=bytes.fromhex(e['data'][2:])
            if len(d)<224:continue
            if e['address'].lower()==FOUR and e['topics'][0]==FT:
                site='four';token='0x'+d[44:64].hex();ref=int.from_bytes(d[64:96],'big')
            elif e['address'].lower()==PORTAL.lower() and e['topics'][0]==TOPIC:
                site='flap';token='0x'+d[108:128].hex()
                pos=int.from_bytes(d[192:224],'big')
                n=int.from_bytes(d[pos:pos+32],'big')
                ref=d[pos+32:pos+32+n].decode(errors='replace').strip().removeprefix('ipfs://')
                if VARIANT!='control':
                    ref=cid(ref)
            else:continue
            if token in seen:continue
            seen.add(token)
            log(dict(event=token,site=site,at=at,ref=ref if site=='four' else digest(ref),tx=e['transactionHash'],**clues(d)))
            pool.submit(measure,t,token,site,ref,e['transactionHash'])
        log(dict(end=time.time()))
if __name__=='__main__':
    with cf.ThreadPoolExecutor(5) as pool:asyncio.run(main(pool))
