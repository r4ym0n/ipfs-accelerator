"""Limited fixture replay using only CID-verified blocks, one sample per directory."""
import json, time, re, subprocess, sys
import fetchd as f
from directory import getblock, links, fields, ids, classify

def data(block):
    return dict(fields(dict(fields(block))[1]))

def replay(i):
    start = time.monotonic()
    out = dict(i=i, blocks=0)
    def get(cid):
        if out['blocks'] >= 12 or not f.decode_cid(cid):
            raise ValueError('budget')
        out['blocks'] += 1
        return getblock(cid, i)
    def file(cid, depth=0):
        if depth > 3:
            raise ValueError('depth')
        b = get(cid)
        if f.decode_cid(cid)[0] == 85:
            return b
        props = data(b)
        if props[1] != 2:
            raise ValueError('not_file')
        body = props.get(2,b'') + b''.join(file(k,depth+1) for _,k in links(b))
        if len(body) != props[3]:
            raise ValueError('size')
        return body
    try:
        b = get(ids[i-1])
        for _ in range(4):
            a = list(links(b))
            if data(b)[1] == 1:
                break
            if data(b)[1] != 5:
                raise ValueError('type')
            if any(len(n)>2 for n,k in a):
                a = [(n[2:],k) for n,k in a if len(n)>2]
                break
            b = get(a[0][1])
        else:
            raise ValueError('depth')
        key = next(k for n,k in a if re.fullmatch(r'[0-9]+(?:[.]json)?',n))
        meta = json.loads(file(key))
        cid,path = f.split_ipfs_ref(meta['image'])
        out['metadata_ms'] = round(1000*(time.monotonic()-start))
        for part in path.strip('/').split('/') if path else []:
            if not re.fullmatch('[a-zA-Z0-9_. -]{1,150}',part) or part in ('.','..'):
                raise ValueError('path')
            root = get(cid)
            if data(root)[1] == 1:
                cid = next(k for n,k in links(root) if n==part)
                continue
            digest = subprocess.check_output(['runs/r161/buckets',part],timeout=2)
            for byte in digest:
                props = data(root)
                if (props[1],props.get(5),props.get(6)) != (5,34,256):
                    raise ValueError('needs_shard_lookup')
                prefix = f'{byte:02X}'
                name, cid = next((n,k) for n,k in links(root) if n.startswith(prefix))
                if name == prefix + part:
                    break
                if name != prefix:
                    raise ValueError('missing')
                root = get(cid)
            else:
                raise ValueError('depth')
        img = file(cid)
        out.update(kind=classify(img), size=len(img))
    except Exception as e:
        out['error'] = type(e).__name__
        if e.args and e.args[0] in ('needs_shard_lookup','size','budget',401,403,429):
            out['reason'] = e.args[0]
    out['ms'] = round(1000*(time.monotonic()-start))
    print(json.dumps(out),flush=True)
    return out.get('reason')

for i in ([8] if sys.argv[1:]==['--last'] else [2,4,6,7,8]):
    if replay(i) in (401,403,429):
        break
    time.sleep(.5)
