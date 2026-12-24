"""After-window only. Cross-check four bindings and recover Flap HTTPS gateway references."""
from watch import *
from live import cid
rows=list(map(json.loads,open('runs/r171/watch.jsonl')))
by={x['token']:x for x in rows if 'token' in x}
seen={}
for e in rows:
    if 'event' not in e or e['event'] not in by:continue
    token=e['event']
    x=by[token]
    if x['site']=='four':
        if BLOCK.is_set():continue
        y,path=lookup(time.monotonic(),token,e['ref'],'addr')
        out=dict(token=token,bound=y.get('bound'),same=bool(path and y['digest']==x.get('id',{}).get('digest')))
        if path:
            out['full']=fetch(time.monotonic(),'static.four.meme',path,'full','')[0]
        log(out)
    elif 'meta' not in x:
        con=http.client.HTTPSConnection('bsc-rpc.publicnode.com',timeout=6)
        con.request('POST','/',json.dumps(dict(jsonrpc='2.0',id=1,method='eth_getTransactionReceipt',params=[e['tx']])),{'Content-Type':'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
        r=json.loads(con.getresponse().read())['result']
        con.close()
        for y in r['logs']:
            if not y['topics'] or y['topics'][0]!=TOPIC or y['address'].lower()!=PORTAL.lower():continue
            d=bytes.fromhex(y['data'][2:])
            if '0x'+d[108:128].hex()!=token:continue
            p=int.from_bytes(d[192:224],'big')
            ref=d[p+32:p+32+int.from_bytes(d[p:p+32],'big')].decode()
            c=cid(ref)
            if not c:continue
            if c not in seen:
                m,img,_=fetch(time.monotonic(),FILE,'/ipfs/'+c,'meta',c)
                seen[c]=dict(meta=m,full=fetch(time.monotonic(),FILE,'/ipfs/'+img,'full',img)[0] if img else {})
            log(dict(token=token,https=ref.startswith('https://'),**seen[c]))
    time.sleep(.25)
