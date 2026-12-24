import http.client,json,time,sys,collections
counts=collections.Counter()
for i,c in enumerate(open(sys.argv[1]),1):
    h=http.client.HTTPSConnection('cid.contact',timeout=5)
    x=dict(i=i,peers={})
    try:
        h.request('GET','/cid/'+c.strip(),headers={'Accept':'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
        r=h.getresponse()
        x['status']=r.status
        if r.status==200:
            for m in json.loads(r.read(1<<20)).get('MultihashResults',[]):
                for p in m.get('ProviderResults',[]):
                    v=p['Provider']
                    x['peers'][v['ID']]=v.get('Addrs',[])
        if r.status in (401,403,429):break
    except Exception as e:x['error']=type(e).__name__
    finally:
        print(json.dumps(x),flush=True)
        h.close()
    time.sleep(.45)
