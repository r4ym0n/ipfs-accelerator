from live import log,fetch
import time,json,http.client,re
tokens={x['event'] for x in map(json.loads,open('runs/r168/four.jsonl')) if 'event' in x}
h=http.client.HTTPSConnection('four.meme',timeout=6)
body=dict(type='NEW',listType='NOR',pageIndex=1,pageSize=20,status='ALL',sort='DESC')
h.request('POST','/meme-api/v1/public/token/search',json.dumps(body),{'Content-Type':'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
r=h.getresponse()
log(dict(status=r.status,total=len(tokens)))
if r.status!=200:raise SystemExit
rows=json.loads(r.read(2<<20)).get('data')
if isinstance(rows,dict):rows=rows.get('list') or rows.get('records')
for row in (rows or [])[:20]:
    t=time.monotonic()
    a=str(row.get('address') or row.get('tokenAddress')).lower()
    if a not in tokens:continue
    path=str(row.get('imgUrl') or row.get('image') or row.get('logo') or row.get('img')).removeprefix('https://static.four.meme')
    if re.fullmatch('/[a-zA-Z0-9_.-]+(?:/[a-zA-Z0-9_.-]+)*',path) and '..' not in path:
        x,_,_=fetch(t,'static.four.meme',path,'full','')
        log(dict(token=a,full=x))
