import hashlib,io,json
from unittest.mock import Mock
from PIL import Image
import pytest
import ad_images,probe

def sample(fmt='PNG'):
    out=io.BytesIO()
    Image.effect_noise((180,180),80).convert('RGB').save(out,fmt)
    data=out.getvalue()
    return b'\x12\x20'+hashlib.sha256(data).digest(),data

@pytest.mark.parametrize('fmt',['PNG','JPEG','GIF','WEBP'])
def test_original(monkeypatch,fmt):
    mh,b=sample(fmt)
    put=Mock(return_value=json.dumps({'Key':probe.rawcid(mh.hex())}).encode())
    monkeypatch.setattr(ad_images.fetchd,'ipfs_api',put)
    assert ad_images.warm('local',mh,b)=='written'
    assert b in put.call_args.kwargs['data']
    assert 'pin=false' in put.call_args.args[1]
    put.return_value=b'{"Key":"wrong"}'
    assert ad_images.warm('local',mh,b)=='wrong_receipt'

def test_bad(monkeypatch):
    mh,b=sample()
    put=Mock()
    monkeypatch.setattr(ad_images.fetchd,'ipfs_api',put)
    assert ad_images.warm('local',mh,b[:-1])=='mismatch'
    assert ad_images.warm('local',mh,b'<svg/>')=='unsupported'
    assert ad_images.warm('local',mh,b+b'a'*262144)=='unsupported'
    put.assert_not_called()

@pytest.mark.parametrize('enabled,truncate',[(False,False),(True,False),(True,True)])
def test_single_request(enabled,truncate):
    mh,b=sample()
    assert len(b)>4096
    h=Mock()
    r=h.getresponse.return_value
    r.status=206
    r.read.side_effect=io.BytesIO(b[:-1] if truncate else b).read
    worker=Mock()
    x=probe.test(h,mh.hex(),'field',0,images=worker if enabled else None)
    assert 'error' not in x
    h.request.assert_called_once()
    assert h.request.call_args.kwargs['headers']['Range']==('bytes=0-262143' if enabled else 'bytes=0-4095')
    if enabled and not truncate:worker.offer.assert_called_once_with(mh,b)
    else:worker.offer.assert_not_called()
