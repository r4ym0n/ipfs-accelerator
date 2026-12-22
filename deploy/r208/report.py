import json,sys,subprocess,csv,statistics,collections,hashlib,io
from pathlib import Path
from PIL import Image
d=Path(__file__).resolve().parents[2]/'runs/r208'
cases=[s.split() for s in Path(__file__).with_name('cases.txt').read_text().splitlines()]
arms=sys.argv[1:] or ['native','batch','control']
def load(arm):
    f=d/arm/'results.jsonl'
    return {r['i']:r for r in map(json.loads,f.read_text().splitlines())} if f.exists() else {}
data={a:load(a) for a in arms}
audit={}
for arm in arms:
    for s in subprocess.check_output([d/'verify',d/arm]).splitlines():
        x=json.loads(s)
        cid=x['CID']
        body=(d/arm/(cid+'.body')).read_bytes()
        sha=hashlib.sha256(body).hexdigest()
        if x['Verified']:
            if cid in audit:assert audit[cid]['sha']==sha
            try:
                im=Image.open(io.BytesIO(body))
                im.load()
                fmt=im.format
            except Exception:
                try:json.loads(body);fmt='JSON'
                except Exception:fmt='other'
            audit[cid]=dict(x,sha=sha,fmt=fmt)
        else:print('unverified',cid,x['Reason'])
rows=[]
for i,(g,c,s,k) in enumerate(cases,1):
    x=audit.get(c,{})
    row=dict(i=i,group=g,cid=c,prior_s=s,prior_KB=k,actual_B=x.get('Size'),links=x.get('Links'),distinct=x.get('Distinct'),raw=x.get('Raw'),pb=x.get('PB'),kind=x.get('fmt'),sha=x.get('sha'))
    for a in arms:
        r=data[a].get(i,{})
        ok=bool(x and r.get('sha')==x['sha'])
        if x and r.get('sha') and not ok:raise ValueError((c,a))
        row.update({a+'_ms':r.get('ms') if ok else None,a+'_status':('verified' if ok else r.get('error','no_audit')) if r else '',a+'_http':r.get('status'),a+'_winner':r.get('winner'),a+'_direct':r.get('direct')})
    rows.append(row)
with (d/'audit.csv').open('w',encoding='utf-8-sig') as f:
    w=csv.DictWriter(f,fieldnames=rows[0]);w.writeheader();w.writerows(rows)
for a in arms:
    print(a,'attempted',len(data[a]),'bodies',sum('sha' in x for x in data[a].values()))
    for g in ['*',*'ABCDEFGH']:
        v=[x[a+'_ms'] for x in rows if (x['group']==g or g=='*') and x[a+'_ms']!=None]
        if v:print(g,len(v),statistics.median(v),[sum(t<=ms for t in v) for ms in [1000,3000,5000,10000]])
for r in rows:
    print(r['i'],r['kind'],r['actual_B'],r['raw'],r['pb'],*[r[a+'_ms'] or '-' for a in arms],r.get('batch_winner'))
