"""Read-only follow-up; no credentials, arbitrary URLs or raw metadata recorded."""
import json,sqlite3,time
from pathlib import Path
import service
from race import fetch
def mh(c):
    d=service.f.decode_cid(c or '')
    if d and d[1]==18:return '1220'+d[2].hex()
def main():
    a={x['mh']:x for x in map(json.loads,Path('live.jsonl').read_text().splitlines()) if x.get('done')}
    im={mh(r['image']) for r in a.values()}
    p=Path('/var/lib/ipfs-preheat70')
    db=sqlite3.connect('file:'+str(p/'state.sqlite')+'?mode=ro',uri=True)
    gw='http://'+json.loads((p/'ready.json').read_text())['gateway']
    try:
        rows=db.execute("select t.token,t.meta_cid,t.cid,s.first_ms from tokens t join token_sources s using(token_key) where first_source='pumpdev'").fetchall()
    finally:db.close()
    out=dict(at=time.time(),n=len(rows),image_only=0,matched=[])
    for token,meta,cid,at in rows:
        x=a.get(mh(meta))
        if not x:
            out['image_only']+=int(mh(cid) in im)
            continue
        image,*_=fetch(gw,meta,True,time.time()+6)
        _,sha,n,_=fetch(gw,image,False,time.time()+6)
        out['matched'].append(dict(mint=token,meta=meta,feed=at/1000,lead=at/1000-x['done'],match_image=mh(image)==mh(x['image'])==mh(cid),match_bytes=sha==x['sha'],n=n))
    print(json.dumps(out))
if __name__=='__main__':main()
