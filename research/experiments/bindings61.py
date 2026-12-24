import json,re
from urllib.parse import unquote
M=re.compile('[1-9A-HJ-NP-Za-km-z]{32,44}')
IMG=re.compile(r'(?:^|/ipfs/|^ipfs://)(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})(?:[?#].*)?$')
def bindings(obj,depth=0):
    if depth>12:return
    if isinstance(obj,str) and obj.startswith(('{','[')):
        try:yield from bindings(json.loads(obj),depth+1)
        except ValueError:pass
    if isinstance(obj,list):
        for v in obj:yield from bindings(v,depth+1)
    if not isinstance(obj,dict):return
    m=set();images=set()
    for k,v in obj.items():
        if isinstance(v,str):
            key=k.lower().replace('_','')
            if key in ('mint','tokenmint','tokenaddress','mintaddress','coinmint') and M.fullmatch(v):m.add(v)
            if key in ('image','imageurl','imageuri','imagecid','logo','logouri','logourl','icon','iconurl','imgurl') and v:images.add(v)
        yield from bindings(v,depth+1)
    if len(m)==len(images)==1:
        match=IMG.search(unquote(next(iter(images)).split("?",1)[0].split("#",1)[0]))
        yield next(iter(m)),match[1] if match else ''
