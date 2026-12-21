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
