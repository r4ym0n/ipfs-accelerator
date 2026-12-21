import json,pytest
from nats_frames import Reader,parse

@pytest.mark.parametrize('headers',[True,False])
@pytest.mark.parametrize('reply',[True,False])
def test_nats_bytes(headers,reply):
    data=json.dumps({'image':'图🌊'},ensure_ascii=False).encode()
    hdr=b'NATS/1.0\r\n\r\n' if headers else b''
    line=(b'HMSG' if headers else b'MSG')+b' advancedNewCoinCreated 4 '
    if reply:line+=b'reply '
    if headers:line+=str(len(hdr)).encode()+b' '
    stream=b'INFO {}\r\n'+line+str(len(data)+len(hdr)).encode()+b'\r\n'+hdr+data+b'\r\nPING\r\n'
    for i in range(len(stream)+1):
        reader=Reader()
        events=list(reader.feed(stream[:i]))+list(reader.feed(stream[i:]))
        assert events==[('INFO',b''),('advancedNewCoinCreated',data),('PING',b'')]
        assert parse(events[1][1])['image']=='图🌊'

def test_no_bad_length():
    with pytest.raises(ValueError):list(Reader().feed(b'HMSG x 4 10 2\r\n'))
    with pytest.raises(ValueError):list(Reader().feed(b'MSG x 4 1\r\naXX'))
    assert parse(json.dumps(json.dumps({'mint':'example'})))['mint']=='example'

def test_public_nested_flags():
    from nats_fields import flags
    item={'mint':'A'*40,'metadata_uri':'ipfs://Qm'+'A'*44,'imageUrl':'https://example.org/ipfs/Qm'+'B'*44}
    assert {'mint','triple','triple_root','uri'} <= flags({'payload':json.dumps([item])})
    assert 'triple' not in flags([{'mint':item['mint']},{'uri':item['metadata_uri'],'image':item['imageUrl']}])

def test_public_url_no_cid():
    from nats_fields import flags
    f=flags({'mint':'A'*40,'uri':'https://example.org/m','image':'https://example.org/i'})
    assert 'triple' in f and 'triple_root' not in f

def test_market_mints_nested():
    from nats_fields import market_mints
    mint='A'*32
    record={'data':json.dumps([{'token_mint':mint}]),'other':mint,'mint':'invalid','deep':'{oops'}
    assert list(market_mints(record))==[mint]
