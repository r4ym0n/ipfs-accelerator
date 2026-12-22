import service
import ads

CID = 'QmZYmLms9sLo6GU6tcZAbBxQzffRPmzLarXwq3LPRftqGM'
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
    monkeypatch.setattr(ads.probe,'test',lambda *a:x)
    mh = '1220'+service.f.decode_cid(CID)[2].hex()
    ads.one(None,mh)
    assert not warmed
    x['verified'] = True
    ads.one(None,mh)
    assert len(warmed)==1 and service.f.same_cid(CID,warmed[0])


def test_ad_receipt_uses_speculative_task(monkeypatch):
    import json
    def capture(path, target, data, headers, timeout, limit):
        assert target == '/v1/tasks'
        assert json.loads(data) == dict(cid=CID, kind='metadata', source='ipni', priority='speculative')
        return json.dumps(dict(cid=CID, blocks=1, root_peer='peer')).encode()
    monkeypatch.setattr(service.f, 'unix_post', capture)
    assert service.f.direct_warm('socket','api', CID, service.f.MAX_META_BYTES, 6,'ipni').via == 'direct'

def test_chain_and_retry_tasks(monkeypatch):
    import json
    requests=[]
    def capture(path,target,data,*args):
        assert target=='/v1/tasks'
        requests.append(json.loads(data))
        return json.dumps(dict(cid=CID,blocks=1,root_peer='peer')).encode()
    monkeypatch.setattr(service.f,'unix_post',capture)
    for src,priority in [('bsc','confirmed'),('solana','confirmed'),('retry','background')]:
        service.f.direct_warm('socket','api',CID,service.f.MAX_IMAGE_BYTES,6,src)
        assert requests[-1]==dict(cid=CID,kind='image',source=src,priority=priority)
