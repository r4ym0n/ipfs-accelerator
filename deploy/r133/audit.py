"""Recheck early R133 matches against the resident gateway and R132 CreateEvent decoder."""
import json,time,sqlite3,sys
from pathlib import Path
from summarize import digest,read
from race import fetch
import chaincheck
def main():
    base=Path('/var/lib/ipfs-preheat70')
    db=sqlite3.connect('file:'+str(base/'state.sqlite')+'?mode=ro',uri=True)
    gw='http://'+json.loads((base/'ready.json').read_text())['gateway']
    raw={x['mh']:x for p in Path('.').glob('w*/live.jsonl') for x in read(p) if x.get('done')}
    for r in json.loads(Path('latest.json').read_text())['matches']:
        if r['lead']<=0:continue
        mint=r['mint']
        out=dict(mint=mint,lead=r['lead'])
        try:
            x=raw[r['mh']]
            assert x['done']==r['done']
            meta,cid=db.execute('select meta_cid,cid from tokens where token_key=? and token=?',('solana:'+mint.lower(),mint)).fetchone()
            assert digest(meta)==r['mh']
            im,_,_,_=fetch(gw,meta,True,time.time()+6)
            _,sha,n,_=fetch(gw,im,False,time.time()+6)
            out.update(bytes_ok=sha==x['sha'] and digest(im)==digest(x['image'])==digest(cid),size=n)
            chaincheck.v=dict(mint=mint,meta=meta,feed=r['feed'],shadow_done=r['done'])
            out.update(chaincheck.main())
        except Exception as exc:
            out['error']=type(exc).__name__
            if str(exc) in ('401','403','429'):
                print(json.dumps(out),flush=True)
                break
        print(json.dumps(out),flush=True)
        time.sleep(1)
    db.close()
    chaincheck.h.close()
if __name__=='__main__':main()
