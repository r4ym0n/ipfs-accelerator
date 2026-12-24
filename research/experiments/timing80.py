import json,sys,datetime,re,base64,statistics,collections
from urllib.parse import urlsplit
def items(v):
    if isinstance(v,list):
        for i in v:yield from items(i)
    if isinstance(v,dict):
        yield v
        for i in v.values():yield from items(i)
entries=json.load(open(sys.argv[1]))['log']['entries']
t=min(datetime.datetime.fromisoformat(e['startedDateTime'].replace('Z','+00:00')).timestamp() for e in entries)
ws=[];nats=[];mints={};counts=collections.Counter()
for e in entries:
    h=urlsplit(e['request']['url']).hostname or ''
    if h=='stream-web.pump.fun' or h.endswith('.nats.realtime.pump.fun'):
        for f in e.get('_webSocketMessages',[]):
            if f['type']!='receive':continue
            b=base64.b64decode(f['data']) if f.get('opcode')==2 else f['data'].encode()
            (ws if h=='stream-web.pump.fun' else nats).append((f['time'],b))
            if h!='stream-web.pump.fun':
                for w in [b'unifiedTradeEvent',b'multichain.trade',b'advancedNewCoinCreated',b'coinImageUpdated']:
                    if w in b:counts[w.decode()]+=1
    if h!='frontend-api-v3.pump.fun' or not 200<=e['response']['status']<300 or e.get('_resourceType') not in ('fetch','xhr'):continue
    c=e['response']['content']
    try:o=json.loads(base64.b64decode(c['text']) if c.get('encoding')=='base64' else c['text'])
    except (KeyError,ValueError):continue
    for r in items(o):
        k=r.get('mint');v=r.get('image_uri');when=r.get('created_timestamp')
        if isinstance(k,str) and re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',k) and isinstance(v,str) and v and isinstance(when,(float,int)) and when/1000>=t:
            mints.setdefault(k.encode(),(v.encode(),when/1000))
diff=[];pairs=0;hasurl=0;cid_hits=0;root_count=0
for k,(v,when) in mints.items():
    if when>ws[-1][0]:continue
    images=[a for a,b in ws[1:] if k in b and v in b]
    if not images:continue
    pairs+=1
    hasurl+=any(v in b for a,b in nats)
    root=re.search(rb'(?:/ipfs/|ipfs://)(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})',v)
    if root:
        root_count+=1
        cid_hits+=any(root[1] in b for a,b in nats)
    hits=[a for a,b in nats if k in b]
    if hits:diff.append(round((min(hits)-min(images))*1000,2))
print('frames',len(nats),counts,'board pairs',pairs,'NATS image URI',hasurl,'CID',cid_hits,root_count)
print('mint delta ms',len(diff),sorted(diff),'early',sum(v<0 for v in diff),'median',statistics.median(diff) if diff else None)
