"""Observe public events, retain only CIDs, public hostnames."""
import asyncio,json,time,sys,os,tempfile
from urllib.parse import urlsplit
import ws_user as ws
import pump_chain as chain
from live_compare import ROOT
def host(ref):
    try:return urlsplit(ref).hostname if isinstance(ref,str) and ref.startswith('https://') else None
    except ValueError:return None

async def main(seconds):
    os.umask(0o077)
    run=tempfile.mkdtemp(dir=ROOT/'runs',prefix='sources-')
    print(run,flush=True)
    with open(run+'/events.jsonl','x') as out:
        def log(**x):print(json.dumps(x),file=out,flush=True)
        def ingest(name,t,mint,uri,img):
            log(kind='signal',source=name,t0=t,token=mint,meta=ws.root(uri),image=ws.root(img),mh=host(uri),ih=host(img))
        def emit(**x):
            if 'token' in x:x['mh']=host(x.pop('ref',None))
            log(kind='chain',**x)
        chain.emit=emit
        task=asyncio.create_task(ws.signals(ingest,log))
        try:
            await chain.run(seconds,'api.mainnet.solana.com',include_http=True)
            await asyncio.sleep(12)
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
if __name__=='__main__':asyncio.run(main(int(sys.argv[1])))
