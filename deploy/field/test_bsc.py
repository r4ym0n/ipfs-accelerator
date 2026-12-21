import json
import asyncio
import queue
from types import SimpleNamespace

import pytest

import bsc
import service
import settings

CID = 'QmZYmLms9sLo6GU6tcZAbBxQzffRPmzLarXwq3LPRftqGM'
TOKEN = '0x'+'Ab'*20


def event():
    def word(n):
        return format(n,'064x')
    text = ('ipfs://'+CID).encode()
    data = ''.join(word(x) for x in (1,0,0,int(TOKEN,16),0,0,224,len(text)))
    return dict(bsc.FLAP_FILTER, data='0x'+data+text.hex().ljust(128,'0'))


def test_flap_and_shrine_dedup(tmp_path):
    store = service.FieldStore(str(tmp_path/'test.db'))
    q = queue.Queue(10)
    feed = bsc.Feed('bsc-flap-ws',None,q,store,None,service.root)
    for bad in [dict(removed=True),dict(data='0x'),dict(topics=[]),dict(address=TOKEN)]:
        feed.on_log(dict(event(),**bad))
    assert q.empty()
    feed.on_log(event())
    feed.on_log(event())
    feed.admit(bsc.f.shrine_candidate(dict(type='new_launch',token=TOKEN,meta=CID)))
    cand = q.get_nowait()
    assert q.empty() and cand.token==TOKEN.lower() and cand.metadata_ref=='ipfs://'+CID
    store.token_done(cand,'test','ok',cid=CID,meta_cid=CID)
    assert store.token_get('bsc',TOKEN)['first_source']=='bsc-flap'
    assert store.token_get('solana',TOKEN) is None
    counters = store.snapshot()['counters']
    assert counters['bsc_admitted']==1 and 'pumpdev_emitted' not in counters
    store.db.close()


def test_four_filter():
    for data in [[dict(address=TOKEN,img='/logo.png')],dict(records=[dict(tokenAddress=TOKEN,image='/logo.png')])]:
        item, = bsc.four_rows(dict(data=data))
        assert bsc.static_path(item.image_ref)=='/logo.png'
    for ref in ['http://127.0.0.1:5001','https://static.four.meme.evil/x',
                bsc.STATIC+'../img',bsc.STATIC+'a?query',bsc.STATIC+'/img']:
        assert not bsc.static_path(ref)


def test_sources(monkeypatch):
    args=SimpleNamespace(bsc_wss='wss://example.org',shrine_bnb_ws='',enable_fourmeme=False)
    def names():
        return [s.name for s in bsc.sources(args,None,None,None,None)]
    monkeypatch.setenv('ENABLE_FLAP','1')
    assert names()==['bsc-flap-ws']
    args.bsc_wss=''
    assert names()==['bsc-flap-rpc']
    args.enable_fourmeme=True
    monkeypatch.setenv('ENABLE_FLAP','0')
    assert names()==['fourmeme']


def test_disabled_and_invalid(monkeypatch):
    for k,v in dict(IPFS_API='http://localhost:5001',IPFS_GATEWAY='http://localhost:8080',
                    ENABLE_BSC='0',ENABLE_FEED='1',BSC_WSS='http://wrong').items():
        monkeypatch.setenv(k,v)
    settings.config()
    monkeypatch.setenv('ENABLE_BSC','1')
    with pytest.raises(settings.ConfigError) as err:
        settings.config()
    assert err.value.issues[0]['field']=='BSC_WSS'


def test_reject_wrong_chain(monkeypatch):
    class WS:
        async def __aenter__(self): return self
        async def __aexit__(self,*exc): pass
        async def send(self,x): assert json.loads(x)['method']=='eth_chainId'
        async def recv(self): return '{"id":1,"result":"0x1"}'
    monkeypatch.setattr(bsc.websockets,'connect',lambda *a,**k: WS())
    feed=bsc.Feed('bsc-flap-ws',SimpleNamespace(bsc_wss='wss://example.org'),None,None,None,None)
    with pytest.raises(ValueError, match='wrong chain'):
        asyncio.run(feed.listen())
