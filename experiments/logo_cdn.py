"""Can the observed image path resolve a mint without the IPFS and src hints?"""
import http.client,json,hashlib,time
from live_compare import ROOT,fetchd
from ws_user import root
def check():
    rows=list(map(json.loads,open(ROOT/'runs/ws-rad_wpec/events.jsonl')))
    for x in [r for r in rows if r['kind']=='user' and r['arm']=='merged' and r['ok']][:3]:
        c=http.client.HTTPSConnection('images.pump.fun',timeout=5)
        row=dict(at=time.time(),token=x['token'])
        try:
            c.request('GET','/coin-image/'+x['token']+'?variant=public',headers={'User-Agent':'ipfs-accelerator-lab/1'})
            r=c.getresponse()
            row['status']=r.status
            if r.status in (401,403,429):break
            link=root(r.getheader('Location'))
            row.update(redirect_cid=bool(link),matches=bool(link and link==x['image']))
            if r.status==200:
                data=r.read((5<<20)+1)
                row.update(image=fetchd.looks_like_image(data),sha_match=hashlib.sha256(data).hexdigest()==x['logo_sha'])
        except Exception as e:row['error']=type(e).__name__
        finally:
            c.close()
            print(json.dumps(row),flush=True)
        time.sleep(1)
if __name__=='__main__':check()
