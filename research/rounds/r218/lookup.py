import http.client, json, concurrent.futures as cf
def lookup(peer):
    for host,path in [('cid.contact','/providers/'),('delegated-ipfs.dev','/routing/v1/peers/')]:
        h=http.client.HTTPSConnection(host, timeout=8)
        try:
            h.request('GET',path+peer,headers={'Accept':'application/json','User-Agent':'ipfs-accelerator-lab/0.3'})
            r=h.getresponse()
            addrs=[]
            if r.status==200:
                obj=json.loads(r.read(200000))
                for item in obj.get('Peers') or [obj.get('AddrInfo',{})]:
                    if item.get('ID')==peer:addrs.extend(item.get('Addrs') or [])
            print(json.dumps([peer,host,r.status,addrs]),flush=True)
        except Exception as e:print(json.dumps([peer,host,type(e).__name__,[]]),flush=True)
        finally:h.close()
with cf.ThreadPoolExecutor(3) as pool:list(pool.map(lookup,[l.split()[1] for l in open('peers')]))
