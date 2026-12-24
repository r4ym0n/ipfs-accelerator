import hashlib
import json
import threading

import service
import fetchd_transport
import ads

CID = 'QmZYmLms9sLo6GU6tcZAbBxQzffRPmzLarXwq3LPRftqGM'
IMAGE = 'QmUqe5qhMvMZkGBxRLLNX1fiQGDHn8rdfAPtipL9GbLXxz'
MINT = '5tKKkQdqm17ZhqxDpXhgEymmhN3LagNnx15jK4qfpump'


def test_ingress():
    assert service.parse({'data':{'mint':MINT,'uri':'ipfs://'+CID}}) == (MINT,CID)
    assert service.parse({'mint':MINT,'uri':'https://example.com/metadata'}) == (MINT,'')
    assert service.parse({'mint':MINT,'uri':'ipfs://'+CID+'/path'}) == (MINT,'')
    assert service.parse({'mint':MINT,'txType':'buy'}) is None
    assert service.parse({'mint':{},'uri':None}) is None


def test_only_verified_candidates(monkeypatch):
    warmed=[]
    monkeypatch.setenv('IPFS_API','unix:///run/acc/kubo.sock')
    monkeypatch.setenv('ACCELERATOR_SOCKET','/run/acc/engine.sock')
    monkeypatch.setattr(service.f,'direct_warm',lambda *a:warmed.append(a[2]))
    x = dict(kind='pb_token_ipfs',image=CID)
    monkeypatch.setattr(ads.probe,'test',lambda *a,**kw:x)
    mh = '1220'+service.f.decode_cid(CID)[2].hex()
    ads.one(None,mh)
    assert not warmed
    x['verified'] = True
    ads.one(None,mh)
    assert len(warmed)==1 and service.f.same_cid(CID,warmed[0])


def test_verified_image_warm_overlaps_metadata(monkeypatch):
    monkeypatch.setenv('IPFS_API','unix:///run/acc/kubo.sock')
    monkeypatch.setenv('ACCELERATOR_SOCKET','/run/acc/engine.sock')
    image_started = threading.Event()
    release_image = threading.Event()
    calls = []
    def send(*a, **kwargs):
        cid = a[2]
        calls.append(cid)
        if service.f.same_cid(cid, IMAGE):
            image_started.set()
            release_image.wait(1)
        else:
            assert image_started.wait(1)
            release_image.set()
    monkeypatch.setattr(service.f,'direct_warm',send)
    monkeypatch.setattr(ads.probe,'test',lambda *a,**kw:dict(kind='pb_token_ipfs',image=IMAGE,verified=True))
    hints = service.f.EarlyRoots('engine','api',send=send,source='ipni')
    mh = '1220'+service.f.decode_cid(CID)[2].hex()
    try:
        ads.one(None,mh,image_tasks=hints)
    finally:
        release_image.set()
    assert any(service.f.same_cid(x, IMAGE) for x in calls)
    assert any(service.f.same_cid(x, CID) for x in calls)


def test_verified_metadata_block_written_without_engine_meta(monkeypatch):
    block = b'{"name":"fixture","symbol":"fix","image":"ipfs://'+IMAGE.encode()+b'"}'
    mh = b'\x12\x20'+hashlib.sha256(block).digest()
    meta = ads.probe.rawcid(mh.hex())
    posts = []
    def put(api, path, data, headers, timeout):
        posts.append((path, data, timeout))
        return json.dumps({'Key':meta}).encode()
    monkeypatch.setattr(service.f, 'ipfs_api', put)
    warmed = []
    monkeypatch.setattr(service.f, 'direct_warm', lambda *a:warmed.append(a))
    monkeypatch.setenv('IPFS_API','unix:///run/acc/kubo.sock')
    def check(*a, **kw):
        kw['metadata'].offer('raw_token_ipfs', mh, block)
        return dict(kind='raw_token_ipfs',image=IMAGE,verified=True)
    monkeypatch.setattr(ads.probe,'test',check)
    ads.one(None,mh.hex())
    assert len(posts)==1 and 'cid-codec=raw' in posts[0][0] and 'pin=false' in posts[0][0]
    assert block in posts[0][1]
    assert not warmed


def test_image_offer_precedes_metadata_write(monkeypatch):
    block = b'{"name":"fixture","symbol":"fix","image":"ipfs://'+IMAGE.encode()+b'"}'
    mh = b'\x12\x20'+hashlib.sha256(block).digest()
    meta = ads.probe.rawcid(mh.hex())
    order = []
    def put(api, path, data, headers, timeout):
        order.append('write')
        return json.dumps({'Key':meta}).encode()
    class Hints:
        def offer(self, ref, meta=False):
            order.append('image')
            return True
    monkeypatch.setattr(service.f, 'ipfs_api', put)
    monkeypatch.setenv('IPFS_API','unix:///run/acc/kubo.sock')
    def check(*a, **kw):
        kw['metadata'].offer('raw_token_ipfs', mh, block)
        return dict(kind='raw_token_ipfs',image=IMAGE,verified=True)
    monkeypatch.setattr(ads.probe,'test',check)
    ads.one(None,mh.hex(),image_tasks=Hints())
    assert order == ['image','write']


def test_ad_receipt_uses_speculative_task(monkeypatch):
    import json
    def capture(path, target, data, headers, timeout, limit):
        assert target == '/v1/tasks'
        assert json.loads(data) == dict(cid=CID, kind='metadata', source='ipni', priority='speculative')
        return json.dumps(dict(cid=CID, blocks=1, root_peer='peer')).encode()
    monkeypatch.setattr(fetchd_transport, 'unix_post', capture)
    assert service.f.direct_warm('socket','api', CID, service.f.MAX_META_BYTES, 6,'ipni').via == 'direct'

def test_chain_and_retry_tasks(monkeypatch):
    import json
    requests=[]
    def capture(path,target,data,*args):
        assert target=='/v1/tasks'
        requests.append(json.loads(data))
        return json.dumps(dict(cid=CID,blocks=1,root_peer='peer')).encode()
    monkeypatch.setattr(fetchd_transport,'unix_post',capture)
    for src,priority in [('bsc','confirmed'),('solana','confirmed'),('retry','background')]:
        service.f.direct_warm('socket','api',CID,service.f.MAX_IMAGE_BYTES,6,src)
        assert requests[-1]==dict(cid=CID,kind='image',source=src,priority=priority)
