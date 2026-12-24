"""One known raw metadata CID, paired same-content connection comparison."""
import asyncio,aiohttp,time,json,statistics
from logo import reused,connected,verified_metadata
import os,re
host=os.environ['PINATA_HOST']
if not re.fullmatch(r'[a-z0-9-]+\.mypinata\.cloud',host): raise ValueError('host')
url='https://'+host+'/ipfs/'
cid='bafkreif7p5e7ksbw46znc563h65f6e42m32wc3z7gj7xwbwv2tnno3dfz4'

async def fetch(http):
    t=time.monotonic()
    row=dict(t=t)
    async with http.get(url+cid,allow_redirects=False,headers={'Accept-Encoding':'identity'},trace_request_ctx=row) as r:
        if r.status!=200: raise ValueError(r.status)
        b=await r.read()
        assert verified_metadata(cid,b)
        row.update(ms=round((time.monotonic()-t)*1000,2),cache=r.headers.get('CF-Cache-Status'),size=len(b))
        row.pop('t')
        return row

async def main():
    trace=aiohttp.TraceConfig()
    trace.on_connection_create_end.append(connected)
    trace.on_connection_reuseconn.append(reused)
    opts=dict(trace_configs=[trace],timeout=aiohttp.ClientTimeout(total=5))
    async with aiohttp.ClientSession(**opts) as shared:
        print(json.dumps(dict(prime=await fetch(shared))),flush=True)
        samples=[]
        for n in range(6):
            async with aiohttp.ClientSession(**opts) as fresh:
                order=[shared,fresh] if n%2 else [fresh,shared]
                result=dict(zip(order,await asyncio.gather(*(fetch(h) for h in order))))
                item=dict(fresh=result[fresh],shared=result[shared])
                print(json.dumps(item),flush=True)
                samples.append(item)
            await asyncio.sleep(1)
        print(json.dumps({k:statistics.median(r[k]['ms'] for r in samples) for k in ('shared','fresh')}))
asyncio.run(main())
