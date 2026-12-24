"""Offline Pump.fun Explore HAR audit. Only print aggregate market data."""
import base64, collections, datetime, json, re, statistics, sys
from urllib.parse import urlsplit, unquote

def timestamp(x):
    return datetime.datetime.fromisoformat(x['startedDateTime'].replace('Z','+00:00')).timestamp()

def objects(o):
    if isinstance(o,dict):
        yield o
        for child in o.values():
            yield from objects(child)
    elif isinstance(o,list):
        for child in o:
            yield from objects(child)

def root(v):
    m=re.search(rb'(?:/ipfs/|ipfs://|^)(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})(?:$|[?#/])',v)
    return m[1] if m else None

def run(path):
    with open(path) as f:
        entries=json.load(f)['log']['entries']
    ws=collections.defaultdict(list)
    candidates={}
    pics=collections.defaultdict(list)
    start=min(map(timestamp,entries))
    topics=collections.Counter()
    for x in entries:
        u=urlsplit(x['request']['url'])
        h=u.hostname or ''
        if h=='images.pump.fun' and x.get('_resourceType')=='image':
            for m in re.findall(rb'(?<![a-zA-Z0-9])[1-9A-HJ-NP-Za-km-z]{32,44}(?![a-zA-Z0-9])',unquote(u.path).encode()):
                pics[m].append(timestamp(x))
        if h=='stream-web.pump.fun' or h.endswith('.nats.realtime.pump.fun'):
            for f in x.get('_webSocketMessages',[]):
                b=base64.b64decode(f['data']) if f.get('opcode')==2 else f['data'].encode()
                if f['type']=='receive':ws[h].append((f['time'],b))
                for term in (b'advancedNewCoinCreated',b'coinImageUpdated',b'unifiedTradeEvent',b'multichain.trade',b'homeFeedNew'):
                    if term in b:topics[(term.decode(),f['type'])]+=1
        if h!='frontend-api-v3.pump.fun' or not 200<=x['response']['status']<300:continue
        if x.get('_resourceType') not in ('fetch','xhr'):continue
        c=x['response']['content']
        body=c.get('text','')
        if c.get('encoding')=='base64':body=base64.b64decode(body)
        try:obj=json.loads(body)
        except ValueError:continue
        for r in objects(obj):
            mint=r.get('mint')
            created=r.get('created_timestamp')
            if not isinstance(mint,str) or not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',mint):continue
            if not isinstance(created,(int,float)) or created/1000<start:continue
            vals=[(r.get(k) or '') for k in ('image_uri','metadata_uri')]
            if not all(isinstance(v,str) for v in vals):continue
            candidates.setdefault(mint.encode(),(x,created/1000,*[v.encode() for v in vals]))
    stream=ws.pop('stream-web.pump.fun')
    print('entries',len(entries),'stream frames',len(stream),'seconds',round(stream[-1][0]-stream[0][0],2),'NATS frames',sum(map(len,ws.values())))
    print('topic frame counts',dict(topics))
    stats=collections.Counter()
    timing=collections.defaultdict(list)
    hits=set()
    for m,(x,t,im,meta) in candidates.items():
        if t>stream[-1][0]:continue
        stats['new']+=1
        if urlsplit(x['request']['url']).path=='/coins-v2/mints':stats['mints_response']+=1
        if not im:continue
        for name,seq in [('nats',[f for s in ws.values() for f in s]),('stream_delta',stream[1:])]:
            if any(m in b for _,b in seq):stats[name+'_mint']+=1
            if any(im in b for _,b in seq):stats[name+'_image']+=1
            if root(meta) and any(root(meta) in b for _,b in seq):stats[name+'_meta_cid']+=1
            hit=next(((w,b) for w,b in seq if m in b and im in b),None)
            if hit is None:continue
            stats[name+'_pair']+=1
            w,b=hit
            if root(im):stats[name+'_image_cid']+=1
            if meta and meta!=im and meta in b:stats[name+'_both_urls']+=1
            if name!='stream_delta':continue
            if '--audit' in sys.argv:
                oldcid=rb'(?<![a-zA-Z0-9])(?:Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})(?![a-zA-Z0-9])'
                oldmint=rb'(?<![a-zA-Z0-9])[1-9A-HJ-NP-Za-km-z]{28,40}pump(?![a-zA-Z0-9])'
                stats['legacy_mint']+=int(m in re.findall(oldmint,b))
                if root(im):
                    c=root(im)
                    j=b.index(im)+im.index(c)
                    stats['legacy_cid']+=int(c in re.findall(oldcid,b))
                    stats['suffix_alnum']+=int(b[j+len(c):j+len(c)+1].isalnum())
                    stats['ipfs_prefix']+=int(b[j-6:j]==b'/ipfs/')
                    stats['cid_v0']+=int(c.startswith(b'Qm'))
                    stats['cid_v1']+=int(c.startswith(b'baf'))
            if root(im):hits.add(root(im))
            if sum(k in b for k in candidates)==1:stats['single_sample_mint']+=1
            measures={'http_start':timestamp(x),'http_end':timestamp(x)+x['time']/1000,'created':t}
            if pics[m]:measures['image_request']=min(pics[m])
            for k,v in measures.items():timing[k].append((v-w)*1000)
    print(dict(stats),'distinct_image_cids',len(hits))
    for k,a in timing.items():
        print(k,len(a),'positive',sum(v>0 for v in a),'min/median/max ms',[round(v,1) for v in (min(a),statistics.median(a),max(a))])
if __name__=='__main__':run(sys.argv[1])

