import chain,asyncio,collections,json,re,urllib.parse
counts=collections.Counter()
seen=set()
def emit(**r):
    if 'token' not in r or r['token'] in seen:return
    seen.add(r['token'])
    key=r['uri_kind']
    if key=='http':
        try:
            u=urllib.parse.urlsplit(r['ref'])
            h=u.hostname or ''
            if re.fullmatch('[a-z0-9.-]{1,100}',h) and u.netloc==h and u.scheme=='https':
                key=h+' '+('query' if u.query else 'plain')+' '+str(len(u.path.split('/'))-1)
        except ValueError:pass
    counts[key]+=1
chain.emit=emit
asyncio.run(chain.run(65,'api.mainnet.solana.com',include_http=True))
print(json.dumps(counts))
