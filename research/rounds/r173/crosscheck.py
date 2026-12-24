"""Verify one-sided event ids against small bounded ranges, no historical timing."""
import sys,json,http.client,time,hashlib
from watch import FOUR,FT,PORTAL,TOPIC
def check(low,high):
    if high-low>180:raise ValueError('window')
    con=http.client.HTTPSConnection('bsc-rpc.publicnode.com',timeout=8)
    body=dict(jsonrpc='2.0',id=1,method='eth_getLogs',params=[dict(address=[FOUR,PORTAL],topics=[[FT,TOPIC]],fromBlock=hex(low),toBlock=hex(high))])
    try:
        con.request('POST','/',json.dumps(body),{'Content-Type':'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
        res=con.getresponse()
        if res.status!=200:raise ValueError(res.status)
        obj=json.loads(res.read(4<<20))
        if 'result' not in obj:raise ValueError(obj['error']['code'])
        for e in obj['result']:
            if e.get('removed'):continue
            d=bytes.fromhex(e['data'][2:])
            a='0x'+(d[44:64] if e['address'].lower()==FOUR else d[108:128]).hex()
            k=e['blockHash']+':'+e['logIndex']
            print(hashlib.sha256((k+a).encode()).hexdigest()[:24])
    finally:con.close()
if __name__=='__main__':
    for pair in sys.argv[1:]:
        check(*map(int,pair.split('-')))
        time.sleep(.35)
