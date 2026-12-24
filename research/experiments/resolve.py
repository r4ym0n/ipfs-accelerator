import subprocess,json,time,re,sys,urllib.request,concurrent.futures
def get(url):
    if "gateway.pinata.cloud" in url:
        return json.loads(subprocess.check_output(["curl","-fsS","--max-filesize","524288","--max-time","12",url]))
    with urllib.request.urlopen(url,timeout=10) as f:return json.loads(f.read(524288))
def parse(url):
    if url.startswith(('ipfs://https://','ipfs://ipfs://')):url=url[7:]
    if url.startswith(('Qm','baf')):url='ipfs://'+url
    m=re.fullmatch(r'(?:ipfs://|https?://[^/]+/ipfs/)(Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{20,180})(/[^?#]*)?(?:[?#].*)?',url)
    return (m[1],m[2] or '') if m else ('','')
def resolve(row):
    row.update(cid='',path='',reason='',start=time.time())
    try:
        if row['launchpad']=='Four.meme':
            obj=get('https://four.meme/meme-api/v1/private/token/get/v2?address='+row['token'])['data']
            assert obj['address'].lower()==row['token'].lower()
        else:
            cid,path=parse(row['uri'])
            if not cid or path:row['reason']='unsupported_metadata';return row
            obj=get('https://gateway.pinata.cloud/ipfs/'+cid)
        url=obj.get('image') or ''
        row['cid'],row['path']=parse(url)
        if not row['cid']:row['reason']='http' if url.startswith('http') else 'missing'
        if url.startswith('https://static.four.meme/'):row['host']='static.four.meme'
    except Exception as e:row['reason']=type(e).__name__+str(getattr(e,'code',''))
    return row
def query(cid):
    t=time.monotonic()
    out=dict(cid=cid,start=time.time(),peers={},status='ok')
    try:
        result=get('https://cid.contact/cid/'+cid)
        for group in result.get('MultihashResults',[]) or []:
            for item in group['ProviderResults']:
                p=item['Provider'];out['peers'][p['ID']]=p.get('Addrs')
    except Exception as e:out['status']=type(e).__name__+str(getattr(e,'code',''))
    out['ms']=round(1000*(time.monotonic()-t))
    return out
if __name__=='__main__':
    from pathlib import Path
    rows=[json.loads(s) for name in ('live.jsonl','flap.jsonl') if Path(name).exists() for s in Path(name).read_text().splitlines()][:int(sys.argv[1])]
    def append(file,fn,items,key):
        with open(file,'a+') as f:
            f.seek(0);seen={x[key] for x in map(json.loads,f)}
            with concurrent.futures.ThreadPoolExecutor(4) as pool:
                for x in pool.map(fn,[v for k,v in items.items() if k not in seen]):
                    print(json.dumps(x),file=f,flush=True)
    append('images.jsonl',resolve,{r['tx']:r for r in rows},'tx')
    append('ipni.jsonl',query,{r['cid']:r['cid'] for r in map(json.loads,open('images.jsonl')) if r['cid']},'cid')
