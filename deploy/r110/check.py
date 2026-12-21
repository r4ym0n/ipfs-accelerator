"""One public CID, diagnostic use only. Never auto-dial a returned address."""
import json,re,time,sys,http.client,urllib.parse
def providers(data):
    if isinstance(data,dict):data=data['Providers']
    if not isinstance(data,list):raise ValueError('schema')
    for r in data:
        if not re.fullmatch('[A-Za-z0-9]{30,100}',r.get('ID','')):continue
        b=r.get('DataAvailableOverBitswap') or {}
        h=r.get('DataAvailableOverHTTP') or {}
        yield dict(id=r['ID'],source=r.get('Source'),bitswap=b.get('Found') is True,http=h.get('Found') is True)
def check(c):
    if not re.fullmatch('Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{40,100}',c):raise ValueError('cid')
    q=urllib.parse.urlencode(dict(cid=c,multiaddr='',ipniIndexer='https://cid.contact',timeoutSeconds=30,httpRetrieval='on'))
    h=http.client.HTTPSConnection('ipfs-check-backend.probelab.io',timeout=36)
    t=time.monotonic()
    try:
        h.request('GET','/check?'+q,headers={'Accept':'application/json','User-Agent':'ipfs-accelerator-lab/1'})
        res=h.getresponse()
        if res.status!=200:return dict(status=res.status)
        rows=list(providers(json.loads(res.read(2<<20))))
        return dict(cid=c,status=200,ms=round((time.monotonic()-t)*1000),providers=rows)
    finally:h.close()
if __name__=='__main__':print(json.dumps(check(sys.argv[1])))
