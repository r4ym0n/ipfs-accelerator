"""Check address and tokenURI availability again after the live window."""
import json,http.client,time
from live import log
def call(token,data):
    c=http.client.HTTPSConnection('bsc-rpc.publicnode.com',timeout=6)
    try:
        c.request('POST','/',json.dumps(dict(jsonrpc='2.0',method='eth_call',id=1,params=[dict(to=token,data=data),'latest'])),{'Content-Type':'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
        r=c.getresponse()
        if r.status!=200:raise ValueError(r.status)
        x=json.loads(r.read(65536))
        return x.get('error',{}).get('code'),len(x.get('result',''))
    finally:c.close()

for x in map(json.loads,open('runs/r168/four.jsonl')):
    if 'event' not in x:continue
    a=x['event']
    log(dict(token=a,name=call(a,'0x06fdde03'),uri=call(a,'0x3c130d90')))
    time.sleep(.3)
