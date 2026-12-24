from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import re
import urllib.request
from urllib.parse import quote, unquote

BSC = ('bsc-rpc.publicnode.com', 'bsc-dataseed.bnbchain.org')
GATEWAYS = ('flap.mypinata.cloud', 'gateway.pinata.cloud', 'ipfs.io', 'dweb.link')
CID = r'(?:Qm[1-9A-HJ-NP-Za-km-z]{44}|b[a-z2-7]{20,180})'


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def fetch(url, payload=None, limit=2 << 20):
    headers = {'User-Agent': 'TokenIPFS/1.0', 'Accept-Encoding': 'identity'}
    body = None
    if payload is not None:
        headers['Content-Type'] = 'application/json'
        body = json.dumps(payload).encode()
    req = urllib.request.Request(url, body, headers)
    with urllib.request.build_opener(NoRedirect).open(req, timeout=9) as response:
        data = response.read(limit + 1)
        if len(data) > limit:
            raise ValueError(f'超过 {limit} 字节上限')
        if response.status != 200 or int(response.headers.get('Content-Length', len(data))) != len(data):
            raise ValueError('响应不完整')
        return data


def rpc(hosts, method, params):
    failures = []
    for host in hosts:
        try:
            result = json.loads(fetch('https://' + host, dict(jsonrpc='2.0', id=1,
                                                            method=method, params=params)))
            if 'error' in result:
                raise ValueError(result['error']['message'])
            return result['result']
        except (OSError, ValueError, KeyError) as exc:
            failures.append(f'{host} {exc}')
    raise ValueError(' / '.join(failures))


def bsc(address):
    errors = []
    for method, selector in [('metaURI', '67605787'), ('contractURI', 'e8a3d485'),
                             ('tokenURI', '3c130d90'), ('uri', 'eac989f8')]:
        try:
            raw = bytes.fromhex(rpc(BSC, 'eth_call', [
                {'to': address, 'data': '0x' + selector}, 'latest'])[2:])
            size = int.from_bytes(raw[32:64], 'big')
            if int.from_bytes(raw[:32], 'big') == 32 and 0 < size <= len(raw)-64:
                return method + '()', raw[64:64+size].decode().strip(), None
        except ValueError as exc:
            errors.append(str(exc))
    url = 'https://four.meme/meme-api/v1/private/token/get/v2?address=' + address
    try:
        obj = json.loads(fetch(url))['data']
        if obj and obj['address'].lower() == address:
            return 'Four.meme', None, obj
    except (OSError, ValueError, KeyError, TypeError) as exc:
        errors.append(str(exc))
    raise ValueError('未找到支持的 BSC 元数据。' + ' '.join(errors[:1]))


def ipfs(uri):
    value = re.split('[?#]', uri.strip())[0]
    value = re.sub(r'^(?:ipfs://)+', '', value)
    value = re.sub(r'^(?:https?://[^/]+/ipfs/|/?ipfs/)', '', value)
    value = re.sub(r'^https?://(b[a-z2-7]+)\.ipfs\.[^/]+', r'\1', value)
    cid, _, path = value.partition('/')
    if not re.fullmatch(CID, cid):
        raise ValueError('未提供可识别的 IPFS CID')
    path = unquote(path)
    if any(part in ('.', '..') for part in path.split('/')):
        raise ValueError('无效的 IPFS 路径')
    return cid, ('/' + quote(path) if path else '')



addresses = """0x90ec9f8d9c1edd96466867e1a8312af004957777
0x1e8b6eeb70afbbf1eb1b2e45af92ba4d728d7777
0xc69e9c4c00a8a296bc9fd9787b479d6f83037777
0x39730fb981ca3ba20cbb535a74b0466013457777
0xa096467c4244f9931b020d49dd0389e6a43cc136
0x600689a49a0a2224a43829c8b96a9e231b806666""".splitlines()
def resolve(a):
    row={'address':a}
    try:
        name,uri,obj=bsc(a)
        row['method']=name
        if uri:
            c,p=ipfs(uri)
            row.update(meta=c,path=p)
            for host in GATEWAYS:
                try:
                    b=fetch('https://'+host+'/ipfs/'+c+p)
                    obj=json.loads(b)
                    row.update(meta_host=host,meta_hash=hashlib.sha256(b).hexdigest())
                    break
                except Exception as exc:
                    row[host]=getattr(exc,'code',type(exc).__name__)
        if obj:
            ref=obj.get('image') or obj.get('imgUrl') or obj.get('image_url')
            row['has_ref']=bool(ref)
            if ref:
                row['image'],row['image_path']=ipfs(ref)
    except Exception as exc:
        row['error']=type(exc).__name__
    print(json.dumps(row),flush=True)
if __name__=='__main__':
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(resolve,addresses))
