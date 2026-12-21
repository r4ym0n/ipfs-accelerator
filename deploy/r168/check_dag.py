"""Offline timing ledger check plus independent UnixFS reconstruction via Filebase."""
import json,hashlib
from directory import getblock,fields,links
import fetchd as f
def file(c,depth=0):
    if depth>3:raise ValueError()
    b=getblock(c,8)
    if f.decode_cid(c)[0]==85:return b
    p=dict(fields(dict(fields(b))[1]))
    children=list(links(b))
    if p[1]!=2 or len(children)>32 or p[3]>8<<20:raise ValueError()
    data=p.get(2,b'')+b''.join(file(k,depth+1) for _,k in children)
    if len(data)!=p[3]:raise ValueError()
    return data
seen={}
for x in map(json.loads,open('runs/r168/pooled.jsonl')):
    if x.get('full',{}).get('verified','skip') is None:
        c=x['image']
        if c not in seen:seen[c]=hashlib.sha256(file(c)).hexdigest()
        print(c,seen[c],seen[c]==x['full']['sha'])
