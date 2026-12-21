import json,base64,datetime,collections,re,statistics
from urllib.parse import urlsplit,unquote
C=collections.Counter
def ts(x):return datetime.datetime.fromisoformat(x['startedDateTime'].replace('Z','+00:00')).timestamp()
def host(x):return urlsplit(x['request']['url']).hostname or ''
def path(x):return unquote(urlsplit(x['request']['url']).path)
def body(x):
 c=x['response'].get('content',{})
 s=c.get('text','')
 return base64.b64decode(s) if c.get('encoding')=='base64' else s.encode()
def frames(x):
 for f in x.get('_webSocketMessages',[]):
  if f['type']=='receive':yield f['time'],base64.b64decode(f['data']) if f['opcode']==2 else f['data'].encode()
def load(p):return json.load(open(p))['log']['entries']

def objs(v):
 if type(v)==dict:
  yield v
  for w in v.values():yield from objs(w)
 elif type(v)==list:
  for w in v:yield from objs(w)
def jsons(e):
 for i,x in enumerate(e):
  if x.get('_resourceType') not in ['fetch','xhr','other','eventsource']:continue
  try:y=json.loads(body(x))
  except Exception:continue
  yield i,x,y

import sys,math
from pathlib import Path
from collections import defaultdict
from datetime import timezone
def summary(xs):
    xs=sorted(xs)
    return dict(n=len(xs),early=sum(x>0 for x in xs),p50=round(statistics.median(xs),1),p95=round(xs[math.ceil(.95*len(xs))-1],1),min=round(xs[0],1),max=round(xs[-1],1)) if xs else dict(n=0)
def typ(x):return x.get('_resourceType','')
def root(s):
    # Recognize common sha2-256 CIDv0 and base32 CIDv1 raw/dag-pb, not content verification.
    for m in re.finditer(r'(?<![A-Za-z0-9])(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})(?![A-Za-z0-9])',unquote(unquote(s or ''))):
        v=m[1]
        if v.startswith('Qm'):
            n=0
            for c in v:n=n*58+'123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'.index(c)
            b=n.to_bytes((n.bit_length()+7)//8,'big')
            if len(b)==34 and b.startswith(b'\x12\x20'):return v
        else:
            b=base64.b32decode(v[1:].upper()+'======')
            if len(b)==36 and b[:4] in (b'\x01\x55\x12\x20',b'\x01\x70\x12\x20'):return v
def end(x):return ts(x)+x['time']/1000
def measure(p):
    e=load(p)
    t0=min(map(ts,e))
    last=max([ts(x) for x in e]+[t for x in e for t,_ in frames(x)])
    out=dict(entries=len(e),start=datetime.datetime.fromtimestamp(t0,timezone.utc).isoformat(),span=round(last-t0,2),
        docs=sum(typ(x)=='document' for x in e),ws=sum(typ(x)=='websocket' for x in e),
        received=sum(1 for x in e for _ in frames(x)),images=sum(typ(x)=='image' for x in e))
    name=Path(p).name
    if name=='gmgn.ai.har':
        out['heartbeat']=sum(json.loads(b).get('channel')=='heartbeat' for x in e if host(x)=='ws.gmgn.ai' for _,b in frames(x))
        out['webp']=sum(typ(x)=='image' and x['response']['content']['mimeType']=='image/webp' for x in e)
        out['xhr304']=sum(typ(x) in ('fetch','xhr') and x['response']['status']==304 for x in e)
    if name=='trade.padre.gg.har':
        out['bytes_histogram']=dict(C(len(b) for x in e if host(x)=='backend.padre.gg' for _,b in frames(x)))
        out['thumbs']=sum(host(x)=='thumbnails.padre.gg' and typ(x)=='image' for x in e)
    if name not in ['flap.sh.har','four.meme.har','raydium.io.har']:return out
    four=name=='four.meme.har'
    ray=name=='raydium.io.har'
    images={};success=set();statuses=defaultdict(list)
    for x in sorted(e,key=ts):
        if typ(x)!='image':continue
        if four:
            if host(x)!='static.four.meme':continue
            k=path(x)
        else:k=root(x['request']['url'])
        if k:
            images.setdefault(k,ts(x));statuses[k].append(x['response']['status'])
            if x['response']['status'] in (200,304):success.add(k)
    observations=[];groups=C();errors=C()
    def add(t,src,m,img,meta,created):
        if not m:return
        if four:
            img=unquote(urlsplit(img).path) if img and (img.startswith('/market/') or urlsplit(img).hostname=='static.four.meme') else None
        else:img=root(img)
        observations.append((t,src,m.lower() if not ray else m,img,root(meta),created))
    for i,x,y in jsons(e):
        h=host(x)
        if ray and h=='launch-mint-v1.raydium.io' and path(x)=='/get/list':
            groups['list']+=1
            for r in objs(y):
                if 'mint' in r and 'createAt' in r:add(end(x),'http',r['mint'],r.get('imgUrl'),r.get('metadataUrl'),r['createAt']/1000)
        if four and h=='four.meme' and path(x).endswith('/public/token/ranking'):
            groups['ranking']+=1
            for r in objs(y):
                if 'tokenAddress'in r:add(end(x),'http',r['tokenAddress'],r.get('img'),None,int(r['createDate'])/1000)
        if name=='flap.sh.har' and h=='bnb.taxed.fun' and path(x).startswith('/v3/board'):
            if x['response']['status']!=200:errors[x['response']['status']]+=1;continue
            tag=(y.get('category'),y.get('sort'))
            groups['/'.join(tag) if tag in [('trending','volume24h_desc'),('graduatinghot','marketcap_desc'),('graduatinghot','volume24h_desc')] else 'other']+=1
            for r in y['items']:
                a=r['coin'];add(end(x),'http',a['address'],a.get('image'),None,int(r['createdAt']))
    if four:
        for x in e:
            if host(x)!='ws.four.meme':continue
            for t,b in frames(x):
                o=json.loads(b);event=o.get('event','')
                src=next((k for k in ['TOKEN_LIST_EVENT','LAST_FILL_EVENT','TICKER_EVENT'] if k in event),'other')
                groups[src]+=1
                for r in objs(o):
                    if 'tokenAddress' in r:
                        add(t,src,r['tokenAddress'],r.get('img') or r.get('image'),None,int(r['createDate'])/1000 if r.get('createDate') else None)
    out.update(groups=dict(groups),errors=dict(errors),image_keys=len(images))
    for src in ['all']+sorted({o[1] for o in observations}):
        rows=sorted([o for o in observations if src=='all' or o[1]==src],key=lambda o:o[0])
        mints=set();pairs=set();dual=set();first={};mapping=defaultdict(set);created={};new=set();imgmap=defaultdict(set)
        for t,_,m,i,meta,ct in rows:
            mints.add(m)
            if ct:
                created[m]=ct
                if t0<=ct<=last:new.add(m)
            if i:
                mapping[m].add(i);imgmap[i].add(m);first.setdefault(i,t)
                if meta:
                    dual.add(m);pairs.add((meta,i))
        overlap=images.keys()&first.keys()
        out[src]=dict(rows=len(rows),addresses=len(mints),created_times=len(created),new=len(new),
             newest_age_s=round(t0-max(created.values()),2) if created else None,with_img=len(mapping),unique_img=len(first),
             dual=len(dual),distinct_dual=len(pairs),conflicting_img=sum(len(v)>1 for v in mapping.values()),
             dual_requested=len({im for _,im in pairs}&overlap),dual_ok=len({im for _,im in pairs}&success),
             status_counts=dict(C(s for i in overlap for s in statuses[i])),failed_only=len(overlap-success),
             shared_img=sum(len(v)>1 for v in imgmap.values()),requested_ok=len(success&overlap),
             leads_ms=summary([(images[i]-first[i])*1000 for i in overlap]),
             first_seen_after_10s=sum(t>t0+10 for t in first.values()))
    if ray:
        srcs=defaultdict(set)
        for _,x,y in jsons(e):
            if host(x)!='launch-mint-v1.raydium.io' or path(x)!='/get/list':continue
            for o in objs(y):
                if not o.get('mint') or not o.get('imgUrl'):continue
                v=o['imgUrl'];k=root(v)
                if k:srcs[k].add('ipfs.io' if urlsplit(v).hostname=='ipfs.io' else 'other')
        g=C()
        for k in srcs.keys()&images.keys():
            label=next(iter(srcs[k])) if len(srcs[k])==1 else 'mixed'
            g[label+('_ok' if k in success else '_no_success')]+=1
        out['source_label']=dict(g)
        history=defaultdict(list)
        for x in sorted(e,key=ts):
            if typ(x)!='image':continue
            k=root(x['request']['url'])
            if k in srcs and k in success and 404 in statuses[k]:history[k].append(x)
        out['timelines']=[[(host(x) if host(x) in ('wsrv.nl','launch-img-proxy-v1.raydium.io') else 'other',x['response']['status'],round((ts(x)-ts(seq[0]))*1000),round((end(x)-ts(seq[0]))*1000)) for x in seq] for seq in history.values()]
        out['mixed_404']=sum(404 in statuses[k] for k in srcs.keys()&success)
        out['mixed_404_requests']=sum(statuses[k].count(404) for k in srcs.keys()&success)
        out['failure_then_success']=sum(statuses[k][0]==404 for k in srcs.keys()&success)
        out['failed_hist']=dict(C(len(statuses[k]) for k in (srcs.keys()&images.keys())-success))
        out['proxy_404']=sum(typ(x)=='image' and host(x)=='wsrv.nl' and x['response']['status']==404 and root(x['request']['url']) in srcs for x in e)
    if four:
        prev=set();inc=[]
        for t in sorted({t for t,s,*_ in observations if s=='TOKEN_LIST_EVENT'}):
            a={m for tt,s,m,*_ in observations if tt==t and s=='TOKEN_LIST_EVENT'}
            inc.append(len(a-prev));prev.update(a)
        out['novel_per_list']=inc
        http={(m,i) for t,s,m,i,*_ in observations if s=='http' and i}
        ws={(m,i) for t,s,m,i,*_ in observations if s=='TOKEN_LIST_EVENT' and i}
        out['same_http_ws']=len(http&ws)
        out['requested_same_address_path']=len({i for m,i in http&ws if i in images})
        bysrc={s:{} for s in ('http','TOKEN_LIST_EVENT','LAST_FILL_EVENT')}
        for t,s,m,i,*_ in sorted(observations,key=lambda r:r[0]):
            if i:bysrc[s].setdefault(i,t)
        w=bysrc['TOKEN_LIST_EVENT'];h=bysrc['http']
        out['ws_without_http']=summary([(images[i]-w[i])*1000 for i in images.keys()&w.keys()-h.keys()])
        out['http_minus_ws']=summary([(h[i]-w[i])*1000 for i in h.keys()&w.keys()])
        out['dual_sources_requested']=len(images.keys()&w.keys()&h.keys())
    return out
if __name__=='__main__':
    print(json.dumps({Path(p).name:measure(p) for p in sorted(sys.argv[1:])},indent=2))
