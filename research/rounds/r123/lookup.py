import json,http.client,re,time
from pathlib import Path
d,=Path('/opt/lab121').glob('std-*')
rows=[x for x in map(json.loads,(d/'events.jsonl').read_text().splitlines()) if x['kind']=='chain' and x['meta']]
samples=[rows[0]]+[x for x in rows if x['token'].endswith('pump')][-3:]
h=http.client.HTTPSConnection('frontend-api-v3.pump.fun',timeout=6)
try:
    for mint in dict.fromkeys(r['token'] for r in samples):
        assert re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',mint)
        t=time.monotonic()
        h.request('GET','/coins-v2/'+mint,headers={'User-Agent':'ipfs-accelerator-lab/1','Accept':'application/json'})
        s=h.getresponse()
        data=s.read(1<<20)
        record=dict(mint=mint,ms=round((time.monotonic()-t)*1000),status=s.status)
        if s.status==200:
            obj=json.loads(data)
            record.update(matched=obj.get('mint')==mint,metadata=bool(obj.get('metadata_uri')),image=bool(obj.get('image_uri')))
        print(json.dumps(record),flush=True)
        if s.status in (401,403,429):break
        time.sleep(.5)
finally:h.close()
