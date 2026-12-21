from explore_live import extract
from image_ab import samples
def test_candidates():
    m=b'B'*44
    cid=b'Qm'+b'A'*44
    row=b'\x12,'+m+b' https://ipfs.io/ipfs/'+cid+b'x'
    assert extract(row)==({m.decode()},{cid.decode()})
    assert len(extract(row+b'\x12,'+b'C'*44)[0])==2
    assert extract(row+b'X'*17000)==(set(),set())
def test_partial_address_rejected():
    assert not extract(b'\x12,'+b'A'*33)[0]
