"""Breadth-first Bitswap traversal followed by CID and UnixFS reconstruction."""
import hashlib,time
from dagrelay import MAX,binary,fields,label,file_car,check

def read(c,fetch,width=8,deadline=None):
    check(1<=width<=8,'width')
    cache={}
    level=[c]
    requests=depth=0
    remaining=MAX
    while level:
        check(depth<=8 and len(cache)+len(level)<=64,'dag_limit')
        following={}
        for start in range(0,len(level),width):
            if deadline is not None and time.monotonic()>=deadline:raise TimeoutError()
            keys=level[start:start+width]
            for key in keys:binary(key)
            data=fetch.many(keys)
            requests+=1
            check(set(data)==set(keys),'incomplete_batch')
            for name in keys:
                b=binary(name)
                raw=data[name]
                remaining-=len(raw)
                check(remaining>=0,'size')
                check(hashlib.sha256(raw).digest()==b[-32:],'hash')
                cache[name]=raw
                if b[:2]==b'\x01\x55':continue
                node=fields(raw)
                check(fields(node[1][0])[1] in ([0],[2]),'not_file')
                for link in node.get(2,[]):
                    child=label(fields(link)[1][0])
                    if child not in cache:following[child]=None
        level=[k for k in following if k not in cache]
        depth+=1
    return file_car(c,cache.__getitem__),requests
