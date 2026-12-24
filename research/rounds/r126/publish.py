"""Read public object timestamps for matched immutable CIDs only. Never replace local receipt time."""
from watch import host,peer
import http.client,json,sys,time,re,glob,email.utils
import service
def main():
    ads=list(map(json.loads,open('ads.jsonl')))
    assert ads[-1]['kind']=='end' and not ads[-1]['stopped']
    events=list(map(json.loads,open(glob.glob('std-*/events.jsonl')[0])))
    keys=set()
    for x in events:
        if x.get('kind') not in ('chain','user'):continue
        for field in ('meta','image'):
            d=service.f.decode_cid(x.get(field,'') or '')
            if d and d[1]==18:keys.add('1220'+d[2].hex())
    c=http.client.HTTPSConnection(host,timeout=4)
    seen=set()
    try:
        for a in ads:
            if a['kind']!='page' or keys.isdisjoint(a['mh']):continue
            for key in [a['ad'],a['key']]:
                if key in seen:continue
                if len(seen)>=100:return
                assert re.fullmatch('baguqeera[a-z2-7]{52}',key)
                seen.add(key)
                t=time.time()
                c.request('HEAD','/'+key,headers={'User-Agent':'ipfs-accelerator-lab/1'})
                r=c.getresponse()
                r.read()
                d=dict(key=key,ad=a['ad'],status=r.status,t=t)
                for h in ('Last-Modified','Date'):
                    if r.getheader(h):d[h]=email.utils.parsedate_to_datetime(r.getheader(h)).timestamp()
                print(json.dumps(d),flush=True)
                if r.status in (401,403,429):return
                time.sleep(.15)
    finally:c.close()
if __name__=='__main__':main()
