import asyncio,websockets,json,time,sqlite3
async def slots(log):
    try:
        async with websockets.connect('wss://api.mainnet.solana.com',open_timeout=6,close_timeout=2,max_size=65536) as ws:
            await ws.send(json.dumps(dict(jsonrpc='2.0',method='slotSubscribe',id=1,params=[])))
            if 'result' not in json.loads(await asyncio.wait_for(ws.recv(),7)):raise ValueError()
            async for msg in ws:
                now=time.time()
                log(kind='slot',at=now,slot=json.loads(msg)['params']['result']['slot'])
    except Exception as e:log(kind='slot_error',error=type(e).__name__)
async def run(chain,log,sec):
    m=asyncio.create_task(slots(log))
    try:
        await asyncio.sleep(2)
        await chain.run(sec,'api.mainnet.solana.com',include_http=True)
        await asyncio.sleep(3)
    finally:
        m.cancel()
        await asyncio.gather(m,return_exceptions=True)
def match(d,log):
    db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro',uri=True,timeout=2)
    try:
        for e in list(map(json.loads,(d/'events.jsonl').open())):
            if e['kind']!='chain' or not e['meta']:continue
            row=db.execute("""select s.first_ms,t.ready_ms,t.cid,t.status from token_sources s join tokens t using(token_key)
            where s.token_key=? and t.token=? and t.meta_cid=? and s.first_source='pumpdev'""",('solana:'+e['token'].lower(),e['token'],e['meta'])).fetchone()
            if row:log(kind='feed_match',token=e['token'],at=row[0]/1000,ready=row[1],image=row[2],ok=row[3]=='ok')
    finally:db.close()
