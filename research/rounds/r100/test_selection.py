from select_peer import public_peer
from rank import load
import json
def test_public():
    suffix='/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ'
    assert public_peer('/ip4/64.185.235.178/tcp/4001'+suffix)
    for ip in ['127.0.0.1','192.168.1.1','169.254.169.254','100.64.0.1','10.0.0.1','224.0.0.1']:
        assert not public_peer('/ip4/'+ip+'/tcp/4001'+suffix)
    assert not public_peer('/ip4/64.185.235.178/tcp/4001'+suffix+'/p2p-circuit')
def test_parse(tmp_path):
    (tmp_path/'roots.json').write_text(json.dumps({'pic':'image'}))
    (tmp_path/'dht.txt').write_text('routing_table 10\npic p 200 [/ip4/127.0.0.1/tcp/4001 /ip4/64.185.235.178/tcp/4001/p2p/relay/p2p-circuit]\npic done 1 5000 context deadline exceeded\n')
    k,h,a=load(tmp_path)
    assert k['pic']=='image' and h['p']['pic']==200 and not a['p']
