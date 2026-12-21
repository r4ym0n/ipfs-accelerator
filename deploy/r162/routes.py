from resolve import addresses,fetch,GATEWAYS,rpc
from urllib.parse import urlsplit
import json, time, hashlib
a=addresses[4]
for url in ['https://api.dexscreener.com/latest/dex/tokens/'+a,
            'https://explorer.elysiumchain.tech/api/v2/tokens/'+a,
            'https://static.four.meme/token-info/bsc/103476359.json']:
    try:
        o=json.loads(fetch(url))
        print(json.dumps(dict(host=urlsplit(url).hostname,pairs=[(p['chainId'],p['baseToken']['symbol'],bool(p.get('info',{}).get('imageUrl'))) for p in (o.get('pairs') or [])[:3] if p['baseToken']['address'].lower()==a],symbol=o.get('symbol'),icon=bool(o.get('icon_url')),doctor=o.get('image')=='https://static.four.meme/market/1220THhColTWzA.jpg')))
    except Exception as e:print(urlsplit(url).hostname,type(e).__name__,getattr(e,'code',None))
row=next(r for r in map(json.loads,open('runs/r162/ids.jsonl')) if r['address']==addresses[3])
for h in GATEWAYS+('ipfs.filebase.io',):
    t=time.monotonic()
    try:
        data=fetch('https://'+h+'/ipfs/'+row['image'])
        print(h,200,len(data),hashlib.sha256(data).hexdigest(),round((time.monotonic()-t)*1000))
    except Exception as e:print(h,type(e).__name__,getattr(e,'code',None))
