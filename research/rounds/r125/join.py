"""Compare first locally verified entry observation to each independent event."""
import sys,json,collections,statistics,csv,math
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
sys.path.insert(0,str(Path(__file__).resolve().parents[3]/'services/fetchd/src'))
from accept import window
from fetchd import decode_cid
def mh(c):
    parsed=decode_cid(c)
    if not parsed or parsed[1]!=18 or len(parsed[2])!=32:return ''
    return '1220'+parsed[2].hex()
def index(raw):
    ads={r['key']:r for r in raw if r['kind']=='ad'}
    hits={}
    direct={}
    for page in sorted((r for r in raw if r['kind']=='page'),key=lambda r:r['t']):
        ad=ads[page['ad']]
        if ad['remove']:continue
        for i,key in enumerate(page['mh']):
            item=(page['t'],page['ad'],ad['depth'],page['page'],i,len(page['mh']))
            hits.setdefault(key,item)
            if ad['depth']==0:direct.setdefault(key,item)
    return hits,direct
def match(rows,raw):
    hits,direct=index(raw)
    feeds={r['token']:r for r in raw if r['kind']=='feed_match'}
    out=[]
    for x in sorted(rows,key=lambda x:x['event']['t0']):
        e=x['event']; k=e['token'];t=e['t0']
        hint=feeds.get(k,{}).get('at')
        race=x.get('race',{});base=x.get('base',{})
        im=next((r['image'] for r in (race,base) if r.get('ok') and mh(r['image'])),None)
        for role,cid in [('meta',e['meta']),('image',im)]:
            if not cid:continue
            key=mh(cid)
            if not key:continue
            r=dict(role=role,cid=cid,mint=k,t0=t,pump=hint,found=key in hits,direct=key in direct,fast=bool(race.get('ok') and race['logo_end']<200))
            if key in hits:
                at,ad,depth,page,i,n=hits[key]
                r.update(ad=ad,at=at,depth=depth,page=page,order=i,size=n,vs_chain=round((t-at)*1000,2))
                if hint:r['vs_pump']=round((hint-at)*1000,2)
                if race.get('ok'):
                    r['vs_meta_end']=round((t-at)*1000+race['metadata_end'],2)
                    r['vs_image_end']=round((t-at)*1000+race['logo_end'],2)
            out.append(r)
    return out
def stats(rs):
    first={}
    for r in rs:first.setdefault(mh(r['cid']),r)
    for name,g in [('events',rs),('distinct',list(first.values()))]:
        print(name,len(g),'found',sum(x['found'] for x in g),'direct',sum(x['direct'] for x in g),'with_feed',sum(x['pump'] is not None for x in g))
        for f in ['vs_chain','vs_pump','vs_meta_end','vs_image_end']:
            t=[x[f] for x in g if f in x]
            if t:print(f,'n/early/>200ms/min/median/max',len(t),sum(v>0 for v in t),sum(v>200 for v in t),min(t),round(statistics.median(t),2),max(t))
    return first
def run(root,adfile,dest,complete=True):
    raw=list(map(json.loads,adfile.read_text().splitlines()))
    if complete:assert raw[-1]['kind']=='end' and not raw[-1]['stopped']
    user=list(map(json.loads,(root/'events.jsonl').read_text().splitlines()))
    rows=window(root)
    print('user events',len(rows),'pre/post seconds',min(x['event']['t0'] for x in rows)-raw[0]['t'],raw[-1]['t']-max(x['event']['t0'] for x in rows))
    out=match(rows,raw+user)
    for role in ['meta','image']:
        print(role)
        stats([r for r in out if r['role']==role])
    if out:
        with dest.open('w') as f:
            w=csv.DictWriter(f,fieldnames=list(dict.fromkeys(k for r in out for k in r)))
            w.writeheader();w.writerows(out)
    return out
if __name__=='__main__':run(*map(Path,sys.argv[1:4]))
