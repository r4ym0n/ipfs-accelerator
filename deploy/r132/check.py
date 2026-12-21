"""Independent public Solana block time and CreateEvent cross-check. Store only matching evidence."""
import http.client,json,time,base64,chain128 as chain
from pathlib import Path
v=json.loads(Path('verified.json').read_text())
h=http.client.HTTPSConnection('api.mainnet-beta.solana.com',timeout=8)
def rpc(method,params):
    h.request('POST','/',json.dumps(dict(jsonrpc='2.0',id=1,method=method,params=params)),{'Content-Type':'application/json','User-Agent':'ipfs-accelerator-lab/1'})
    res=h.getresponse()
    if res.status!=200:raise RuntimeError(res.status)
    o=json.loads(res.read(4<<20))
    if 'error' in o:raise RuntimeError(o['error']['code'])
    return o['result']
def main():
    params={'limit':500,'commitment':'confirmed'}
    sigs=[]
    for _ in range(3):
        part=rpc('getSignaturesForAddress',[v['mint'],params])
        sigs+=part
        if len(part)<500 or (part[-1]['blockTime'] or 0)<v['shadow_done']:break
        params['before']=part[-1]['signature']
        time.sleep(1)
    print('seen',len(sigs))
    choices=[x for x in reversed(sigs) if not x['err'] and (x['blockTime'] or 0)<v['feed']+30]
    for item in choices[:4]:
        time.sleep(.8)
        tx=rpc('getTransaction',[item['signature'],dict(encoding='json',commitment='confirmed',maxSupportedTransactionVersion=0)])
        if not tx or tx['meta']['err']:continue
        stack=[]
        for l in tx['meta']['logMessages'] or []:
            if l.startswith('Program ') and ' invoke [' in l:stack.append(l.split()[1])
            elif stack and (l=='Program '+stack[-1]+' success' or l.startswith('Program '+stack[-1]+' failed:')):stack.pop()
            elif stack and stack[-1]==chain.PROGRAM and l.startswith('Program data: '):
                e=chain.decode(base64.b64decode(l[14:],validate=True))
                if e and e['token']==v['mint'] and e['meta']==v['meta']:
                    return dict(mint=e['token'],meta=e['meta'],slot=tx['slot'],sig=item['signature'],blockTime=tx['blockTime'],ahead_s=tx['blockTime']-v['shadow_done'])
    return dict(unmatched=True)
try:
    result=main();print(result);Path('chaincheck.json').write_text(json.dumps(result))
finally:h.close()
