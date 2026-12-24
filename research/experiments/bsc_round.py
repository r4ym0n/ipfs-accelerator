"""Compare public BSC launch pages with contract logs and an independent reader."""
import asyncio,hashlib,http.client,json,subprocess,sys,time,websockets
from pathlib import Path
from logo_sources import ROOT,main
from live_compare import fetchd
import ws_user
four='0x5c952063c7fc8610ffdb798152d69f0b9550762b'
topic='0x396d5e902b675b032348d3d2e9517ee8f0c4a926603fbc075d3d282ff00cad20'
def four_read(token,t,log):
    r=dict(kind='four_read',token=token)
    c=http.client.HTTPSConnection('four.meme',timeout=4)
    try:
        c.request('GET','/meme-api/v1/private/token/get/v2?address='+token,headers={'User-Agent':'ipfs-accelerator-lab/1'})
        res=c.getresponse()
        r['status']=res.status
        if res.status!=200:return
        d=json.loads(res.read(524288))['data']
        if not isinstance(d,dict) or str(d.get('address')).lower()!=token:return
        link=d.get('image')
        if isinstance(link,str) and link.startswith('https://static.four.meme/'):
            r.update(digest=hashlib.sha256(link.split('?')[0].encode()).hexdigest(),ready=time.time())
    except Exception as e:r['error']=type(e).__name__
    finally:
        c.close()
        log(**r)

async def collect(seconds,log,gw,pool):
    run=Path.cwd()
    assert run.parent==ROOT/'runs'
    seen=set()
    last=0
    with subprocess.Popen([ROOT/'.browser-env/bin/python',ROOT/'research/experiments/public_pages.py',run,'firefox',str(seconds-12),'four','flap'],cwd=ROOT) as b:
        async with websockets.connect('wss://bsc-rpc.publicnode.com',open_timeout=8) as ws:
            for i,(address,signature) in enumerate([(four,topic),(fetchd.FLAP_PORTAL,fetchd.FLAP_TOPIC0)],1):
                await ws.send(json.dumps(dict(jsonrpc='2.0',id=i,method='eth_subscribe',params=['logs',dict(address=address,topics=[signature])])))
            end=time.monotonic()+seconds
            while time.monotonic()<end:
                try:msg=json.loads(await asyncio.wait_for(ws.recv(),end-time.monotonic()))
                except asyncio.TimeoutError:break
                t=time.time()
                if 'id' in msg:
                    log(kind='subscription',id=msg['id'],ok=bool(msg.get('result')))
                    continue
                ev=msg['params']['result']
                if ev.get('removed'):continue
                if ev['address'].lower()==four:
                    token='0x'+ev['data'][90:130].lower()
                    platform='four'
                    meta=''
                else:
                    cand=fetchd.flap_candidate_from_log(ev)
                    if not cand:continue
                    token=cand.token.lower()
                    platform='flap'
                    meta=ws_user.root(cand.metadata_ref)
                if token in seen:continue
                seen.add(token)
                x=dict(t0=t,token=token,meta=meta,platform=platform)
                log(kind='chain',**x)
                if platform=='flap':pool.submit(ws_user.user,'independent',gw,x,log)
                elif '--four-lookup' in sys.argv and t-last>=1:
                    last=t
                    pool.submit(four_read,token,t,log)
        log(kind='browser_end',code=await asyncio.to_thread(b.wait))
if __name__=='__main__':main(int(sys.argv[1]),'bsc-pages',collect)
