import service,chain,json,time,threading,http.client,asyncio,concurrent.futures as cf
HOST='gateway-v3.pinata.cloud'
stop=threading.Event()
def fetch(c,h,arm,t):
    start=time.monotonic()
    r=dict(cid=c,arm=arm,reused=h.sock is not None,delay=round(1000*(time.time()-t),2))
    def ms():return round(1000*(time.monotonic()-start),2)
    try:
        if not h.sock:h.connect()
        r['connect']=ms()
        h.request('GET','/ipfs/'+c+'?format=raw',headers={'User-Agent':'ipfs-accelerator-lab/1','Accept':'application/vnd.ipld.raw'})
        response=h.getresponse()
        r.update(headers=ms(),status=response.status)
        if response.status in (401,403,429):stop.set()
        data=response.read((1<<20)+1)
        r.update(end=ms(),size=len(data),verified=response.status==200 and len(data)<=1<<20 and service.f.verify_block(service.f.decode_cid(c),data))
        if len(data)>1<<20:h.close()
    except Exception as e:
        r['error']=type(e).__name__
        h.close()
    finally:
        if arm=='new':h.close()
    return r
def main():
    seen=set()
    busy=threading.Lock()
    cached=http.client.HTTPSConnection(HOST,timeout=4)
    with cf.ThreadPoolExecutor(3) as pool:
        def pair(c,t):
            try:
                jobs=[('pool',cached),('new',http.client.HTTPSConnection(HOST,timeout=4))]
                if len(seen)%2:jobs.reverse()
                tasks=[pool.submit(fetch,c,h,a,t) for a,h in jobs]
                print(json.dumps([f.result() for f in tasks]),flush=True)
            finally:busy.release()
        def emit(**e):
            c=e.get('meta')
            if not c or c in seen or stop.is_set() or len(seen)>=32 or not busy.acquire(False):return
            seen.add(c)
            pool.submit(pair,c,e['t0'])
        chain.emit=emit
        asyncio.run(chain.run(100,'api.mainnet.solana.com'))
    cached.close()
    print(json.dumps(dict(count=len(seen),stopped=stop.is_set())))
if __name__=='__main__':main()
