"""Separate Four.meme creation feed. Follow only static.four.meme JSON and image."""
import asyncio,json,re,sys,time,http.client,concurrent.futures as cf
import websockets
from live import log,fetch
P='0x5c952063c7fc8610ffdb798152d69f0b9550762b'
T='0x396d5e902b675b032348d3d2e9517ee8f0c4a926603fbc075d3d282ff00cad20'
HOST='static.four.meme'
def path(s):
    if isinstance(s,str) and re.fullmatch('https://static[.]four[.]meme/[a-zA-Z0-9_.-]+(?:/[a-zA-Z0-9_.-]+)*',s) and '..' not in s:
        return s[len('https://'+HOST):]
    raise ValueError('nonstatic')

def trial(t,token):
    x={'token':token}
    def ms():return round(1000*(time.monotonic()-t))
    def call(h,p,body=None):
        con=http.client.HTTPSConnection(h,timeout=5)
        try:
            con.request('GET' if body is None else 'POST',p,body,{'User-Agent':'ipfs-accelerator-lab/0.2','Content-Type':'application/json'})
            r=con.getresponse()
            x['status']=r.status
            if r.status!=200:raise ValueError('http')
            return json.loads(r.read(131072))
        finally:con.close()
    try:
        result=call('bsc-rpc.publicnode.com','/',json.dumps(dict(jsonrpc='2.0',method='eth_call',id=1,params=[dict(to=token,data='0x3c130d90'),'latest'])))
        x['rpc']=ms()
        d=bytes.fromhex(result['result'][2:])
        n=int.from_bytes(d[32:64],'big')
        if not 0<n<=512 or int.from_bytes(d[:32],'big')!=32:raise ValueError('abi')
        meta=call(HOST,path(d[64:64+n].decode()))
        x['meta']=ms()
        x['full'],_,_=fetch(t,HOST,path(meta['image']),'full','')
    except Exception as e:x['error']=type(e).__name__
    finally:log(x)

async def main(pool):
    async with websockets.connect('wss://bsc-rpc.publicnode.com',open_timeout=10) as ws:
        await ws.send(json.dumps(dict(jsonrpc='2.0',method='eth_subscribe',params=['logs',dict(address=P,topics=[T])],id=1)))
        sub=json.loads(await asyncio.wait_for(ws.recv(),10))['result']
        stop=time.monotonic()+90
        seen=set()
        log(dict(start=time.time()))
        while len(seen)<12 and time.monotonic()<stop:
            try:raw=await asyncio.wait_for(ws.recv(),stop-time.monotonic())
            except asyncio.TimeoutError:break
            t=time.monotonic()
            p=json.loads(raw).get('params',{})
            if p.get('subscription')!=sub:continue
            ev=p['result']
            if ev.get('removed') or ev['address'].lower()!=P or ev['topics'][0]!=T:continue
            token='0x'+ev['data'][90:130].lower()
            if not re.fullmatch('0x[a-f0-9]{40}',token) or token in seen:continue
            seen.add(token)
            log(dict(event=token,at=time.time()))
            pool.submit(trial,t,token)
        log(dict(end=time.time()))
with cf.ThreadPoolExecutor(3) as pool:asyncio.run(main(pool))
