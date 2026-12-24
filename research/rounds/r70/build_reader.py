"""Reuse the approved VM chain decoder and paired client without extra deployment dependencies."""
from pathlib import Path
d=Path(__file__).resolve().parent
e=d.parents[3]/'research/experiments'
def part(fname,a,b):
    t=(e/fname).read_text()
    return t[t.index(a):t.index(b)]
chain=(e/'pump_chain.py').read_text().replace('from dagrelay import B58,parse,binary','from service import f\nB58=f.B58_ALPHABET\ndef binary(c):\n    if not f.decode_cid(c):raise ValueError\n'+part('resolve.py','def parse(','def resolve('))
(d/'chain.py').write_text(chain)
(d/'reader.py').write_text('import hashlib,http.client,time,json\nfrom service import f as fetchd,root\n'+part('ws_user.py','def user(','async def signals('))
