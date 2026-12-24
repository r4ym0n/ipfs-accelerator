"""Historical reachability checks, never included in live latency."""
import http.client,json,time
from live_compare import ROOT
from ws_user import root
def check():
    items=[x for x in map(json.loads,open(ROOT/'runs/ws-rad_wpec/events.jsonl')) if x['kind']=='user' and x['arm']=='merged' and x['ok']]
    for route in ('coins-v2','coins','list'):
        for x in items[:1 if route=='list' else 3]:
            conn=http.client.HTTPSConnection('frontend-api-v3.pump.fun',timeout=6)
            path=('/'+route+'/'+x['token'] if route!='list' else '/coins?limit=25&sort=created_timestamp&order=DESC')
            rec=dict(route=route,at=time.time())
            try:
                conn.request('GET',path,headers={'User-Agent':'ipfs-accelerator-lab/1'})
                r=conn.getresponse()
                rec['status']=r.status
                data=r.read(1<<20)
                if r.status==200:
                    d=json.loads(data)
                    if isinstance(d,list):
                        rec.update(count=len(d),images=sum(bool(root(y.get('image_uri'))) for y in d),newest_ms=max((y.get('created_timestamp') or 0 for y in d),default=0))
                    else:rec.update(mint_match=d.get('mint')==x['token'],image_match=root(d.get('image_uri'))==x['image'])
                if r.status in (401,403,429):break
            except Exception as e:rec['error']=type(e).__name__
            finally:
                conn.close()
                print(json.dumps(rec),flush=True)
            time.sleep(.6)
if __name__=='__main__':check()
