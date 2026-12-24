"""Only public market data flags, never retain a payload or URL."""
import json,re
MINT=re.compile(r'[1-9A-HJ-NP-Za-km-z]{32,44}')
CID=re.compile(r'(?<![a-zA-Z0-9])(?:Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})(?![a-zA-Z0-9])')
def flags(obj,depth=0):
    found=set()
    if depth>14:return found
    if isinstance(obj,str):
        if CID.search(obj):found.add('cid')
        if obj.startswith(('https://','ipfs://')):found.add('uri')
        if obj.startswith(('{','[')):
            try:found.update(flags(json.loads(obj),depth+1))
            except ValueError:pass
    elif isinstance(obj,list):
        for v in obj:found.update(flags(v,depth+1))
    elif isinstance(obj,dict):
        here=set()
        for k,v in obj.items():
            k=k.lower().replace('_','')
            if isinstance(v,str) and v:
                if k in ('mint','tokenmint','mintaddress','tokenaddress','coinmint') and MINT.fullmatch(v):here.add('mint')
                if k in ('image','imageuri','imageurl','imagecid','logo','logourl','icon','iconurl'):here.add('image')
                if k in ('metadata','metadatauri','metadataurl','metadatacid','uri'):here.add('meta')
                if CID.search(v):
                    if k in ('image','imageuri','imageurl','imagecid','logo','logourl'):here.add('image_root')
                    if k in ('metadata','metadatauri','metadataurl','metadatacid','uri'):here.add('meta_root')
            found.update(flags(v,depth+1))
        if {'mint','image','meta'}<=here:here.add('triple')
        if {'mint','image_root','meta_root'}<=here:here.add('triple_root')
        found.update(here)
    return found

def market_mints(obj,level=0):
    if level>14:return
    if isinstance(obj,list):
        for item in obj:yield from market_mints(item,level+1)
    if isinstance(obj,dict):
        for k,v in obj.items():
            if k.lower().replace('_','') in ('mint','tokenmint','mintaddress','tokenaddress','coinmint') and isinstance(v,str) and MINT.fullmatch(v):yield v
            elif isinstance(v,(dict,list)):yield from market_mints(v,level+1)
            elif isinstance(v,str) and v.startswith(('{','[')):
                try:yield from market_mints(json.loads(v),level+1)
                except ValueError:pass
