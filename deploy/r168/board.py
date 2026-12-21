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

seen_at={}
async def watch():
    async with websockets.connect('wss://bsc-rpc.publicnode.com',open_timeout=10) as ws:
        await ws.send(json.dumps(dict(jsonrpc='2.0',method='eth_subscribe',params=['logs',dict(address=P,topics=[T])],id=1)))
        sub=json.loads(await asyncio.wait_for(ws.recv(),10))['result']
        async for raw in ws:
            t=time.monotonic()
            p=json.loads(raw).get('params',{})
            if p.get('subscription')!=sub:continue
            ev=p['result']
            if ev.get('removed') or ev['address'].lower()!=P or ev['topics'][0]!=T:continue
            a='0x'+ev['data'][90:130].lower()
            if a not in seen_at:
                seen_at[a]=t
                log(dict(event=a,at=t))

def poll():
    h=http.client.HTTPSConnection('four.meme',timeout=6)
    try:
        body=dict(type='NEW',listType='NOR',pageIndex=1,pageSize=20,status='ALL',sort='DESC')
        h.request('POST','/meme-api/v1/public/token/search',json.dumps(body),{'Content-Type':'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
        r=h.getresponse()
        log(dict(status=r.status))
        if r.status!=200:return None
        rows=json.loads(r.read(2<<20)).get('data')
        if isinstance(rows,dict):rows=rows.get('list') or rows.get('records')
        return (rows or [])[:20]
    finally:h.close()
async def main():
    task=asyncio.create_task(watch())
    done=set()
    for _ in range(7):
        await asyncio.sleep(15)
        if task.done():await task;raise RuntimeError()
        rows=await asyncio.to_thread(poll)
        if rows is None:break
        at=time.monotonic()
        for r in rows:
            a=str(r.get('address') or r.get('tokenAddress')).lower()
            if a not in seen_at or a in done or seen_at[a]>at:continue
            url=str(r.get('imgUrl') or r.get('image') or r.get('logo') or r.get('img'))
            if url.startswith('/'):url='https://'+HOST+url
            try:p=path(url)
            except ValueError:continue
            done.add(a)
            x,_,_=await asyncio.to_thread(fetch,seen_at[a],HOST,p,'full','')
            log(dict(token=a,discovery=round((at-seen_at[a])*1000),full=x))
    task.cancel()
    await asyncio.gather(task,return_exceptions=True)
asyncio.run(main())
