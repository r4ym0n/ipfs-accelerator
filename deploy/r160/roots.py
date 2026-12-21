import json,ssl,http.client,time,sys,concurrent.futures as cf
from probe import ids,classify
import fetchd as f
def test(i,c,host):
    name=host.split('.')[0]
    cl=http.client.HTTPSConnection(host,timeout=9)
    t=time.monotonic()
    result=dict(i=i,source=host)
    try:
        raw=name!='cid'
        url='/ipfs/'+c+'?format=raw' if raw else '/cid/'+c
        cl.request('GET',url,headers={'Accept':'application/vnd.ipld.raw' if raw else 'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
        r=cl.getresponse()
        result.update(status=r.status,hdr=round(1000*(time.monotonic()-t)))
        if r.status==200:
            d=r.read((4<<20)+1)
            result['size']=len(d)
            if raw:
                parsed=f.decode_cid(c)
                result['verified']=f.verify_block(parsed,d)
                if result['verified']:result['kind']=classify(d)
            else:
                obj=json.loads(d)
                result['peers']=list(set(p['Provider']['ID'] for m in obj.get('MultihashResults',[]) for p in m.get('ProviderResults',[])))
    except Exception as e:result.update(error=type(e).__name__)
    finally:
        cl.close()
        result['ms']=round(1000*(time.monotonic()-t))
        print(json.dumps(result),flush=True)
    return result.get('status')
def series(host):
    for idx in [9,2,1,3,4,5,6,7,8,10]:
        if test(idx,ids[idx-1],host) in (401,403,429): break
        time.sleep(.35)
if __name__=='__main__':
    with cf.ThreadPoolExecutor(3) as p:list(p.map(series,['cid.contact','gateway-v3.pinata.cloud','ipfs.io']))
