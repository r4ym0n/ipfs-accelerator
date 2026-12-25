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
    feed = bsc.Feed('bsc-flap-ws',None,q,store,service.root)
    for bad in [dict(removed=True),dict(data='0x'),dict(topics=[]),dict(address=TOKEN)]:
        feed.on_log(dict(event(),**bad))
    assert q.empty()
    feed.on_log(event())
    feed.on_log(event())
    shrine = bsc.Feed('shrine-bnb',None,q,store,service.root)
    shrine.admit(bsc.f.shrine_candidate(dict(type='new_launch',token=TOKEN,meta=CID)))
    cand = q.get_nowait()
    assert q.empty() and cand.token==TOKEN.lower() and cand.metadata_ref=='ipfs://'+CID
    store.token_done(cand,'test','ok',cid=CID,meta_cid=CID)
    assert store.token_get('bsc',TOKEN)['first_source']=='bsc-flap'
    assert store.token_get('solana',TOKEN) is None
    counters = store.snapshot()['counters']
    assert counters['bsc_admitted']==1 and 'pumpdev_emitted' not in counters
    assert counters['feed_events_bsc_bsc-flap-ws']==2
    assert counters['feed_events_bsc_shrine-bnb']==1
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
    monkeypatch.setenv('INTAKE_BSC_FLAP_ENABLED','1')
    assert names()==['bsc-flap-ws']
    args.bsc_wss='wss://one.example,wss://two.example,wss://one.example'
    assert names()==['bsc-flap-ws','bsc-flap-ws-2']
    args.bsc_wss=''
    assert names()==['bsc-flap-rpc']
    args.enable_fourmeme=True
    monkeypatch.setenv('INTAKE_BSC_FLAP_ENABLED','0')
    assert names()==['fourmeme']
    monkeypatch.setenv('INTAKE_BSC_NEWBLOCK_ENABLED','1')
    assert names()==['fourmeme','bsc-newblock']


def test_sources_register_metadata_prewarmer(tmp_path):
    store = service.FieldStore(str(tmp_path/'test.db'))
    args = SimpleNamespace(bsc_wss='', shrine_bnb_ws='', enable_fourmeme=False)
    early = object()
    bsc.sources(args, None, store, early, service.root)
    assert store.metadata_prewarmers['bsc'] is early
    store.db.close()


def test_disabled_and_invalid(monkeypatch):
    for k,v in dict(IPFS_API='http://localhost:5001',IPFS_GATEWAY='http://localhost:8080',
                    INTAKE_BSC_ENABLED='0',ENABLE_FEED='1',INTAKE_BSC_FLAP_WSS_ENDPOINT='http://wrong').items():
        monkeypatch.setenv(k,v)
    settings.config()
    monkeypatch.setenv('INTAKE_BSC_ENABLED','1')
    with pytest.raises(settings.ConfigError) as err:
        settings.config()
    assert err.value.issues[0]['field']=='INTAKE_BSC_FLAP_WSS_ENDPOINT'
    monkeypatch.setenv('INTAKE_BSC_FLAP_WSS_ENDPOINT','wss://one.example,wss://two.example')
    settings.config()
    assert settings.effective_features()['preheat']['sources'] == ['pumpdev','flap_ws','flap_ws_2']
    monkeypatch.setenv('INTAKE_BSC_FLAP_WSS_ENDPOINT','wss://one.example,,wss://two.example')
    with pytest.raises(settings.ConfigError) as err:
        settings.config()
    assert err.value.issues[0]['field']=='INTAKE_BSC_FLAP_WSS_ENDPOINT'


def test_newblock_settings_validation(monkeypatch):
    for k, v in dict(IPFS_API='http://127.0.0.1:5001', IPFS_GATEWAY='http://127.0.0.1:8080',
                     ENABLE_FEED='1', INTAKE_BSC_ENABLED='1', INTAKE_BSC_FLAP_ENABLED='0', INTAKE_BSC_NEWBLOCK_ENABLED='1').items():
        monkeypatch.setenv(k, v)
    with pytest.raises(settings.ConfigError) as err:
        settings.config()
    assert err.value.issues[0]['field'] == 'INTAKE_BSC_NEWBLOCK_TARGET'
    monkeypatch.setenv('INTAKE_BSC_NEWBLOCK_TARGET', 'enode://' + 'ab' * 64 + '@127.0.0.1:30311')
    settings.config()
    assert 'newblock' in settings.effective_features()['preheat']['sources']
    monkeypatch.setenv('INTAKE_BSC_NEWBLOCK_TARGET', 'enode://bad@127.0.0.1:30311')
    with pytest.raises(settings.ConfigError) as err:
        settings.config()
    assert err.value.issues[0]['field'] == 'INTAKE_BSC_NEWBLOCK_TARGET'


def test_stall_watchdog_and_live_parallel_source(tmp_path, monkeypatch):
    handshake = ['{"id":1,"result":"0x38"}', '{"id":2,"result":"sub"}']

    class BaseWS:
        async def __aenter__(self): return self
        async def __aexit__(self,*exc): pass
        async def send(self,x): pass

    class SilentWS(BaseWS):
        def __init__(self): self.rows=list(handshake)
        async def recv(self):
            if self.rows: return self.rows.pop(0)
            await asyncio.sleep(60)

    args = SimpleNamespace(bsc_wss='', shrine_bnb_ws='')
    store = service.FieldStore(str(tmp_path/'state.sqlite'))
    feed = bsc.Feed('bsc-flap-ws', args, queue.Queue(), store, service.root, endpoint='wss://silent.example')
    feed.stall_timeout = .2
    monkeypatch.setattr(bsc.websockets, 'connect', lambda *a,**k: SilentWS())
    with pytest.raises(TimeoutError, match='subscription stalled'):
        asyncio.run(feed.listen())

    class LiveWS(BaseWS):
        def __init__(self):
            self.rows = list(handshake) + [json.dumps({'method':'eth_subscription','params':{'subscription':'sub','result':event()}})]
        async def recv(self):
            if self.rows: return self.rows.pop(0)
            raise RuntimeError('done')

    live = bsc.Feed('bsc-flap-ws-2', args, queue.Queue(), store, service.root, endpoint='wss://live.example')
    monkeypatch.setattr(bsc.websockets, 'connect', lambda *a,**k: LiveWS())
    with pytest.raises(RuntimeError, match='done'):
        asyncio.run(live.listen())
    counters = store.snapshot()['counters']
    assert counters['feed_events_bsc_bsc-flap-ws-2'] == 1
    store.db.close()


def test_reject_wrong_chain(monkeypatch):
    class WS:
        async def __aenter__(self): return self
        async def __aexit__(self,*exc): pass
        async def send(self,x): assert json.loads(x)['method']=='eth_chainId'
        async def recv(self): return '{"id":1,"result":"0x1"}'
    monkeypatch.setattr(bsc.websockets,'connect',lambda *a,**k: WS())
    feed=bsc.Feed('bsc-flap-ws',SimpleNamespace(bsc_wss='wss://example.org'),None,None,None)
    with pytest.raises(ValueError, match='wrong chain'):
        asyncio.run(feed.listen())


def test_solana_logs_source_uses_field_admission(tmp_path, monkeypatch):
    mint = bytes(range(32))
    uri = 'https://example.test/metadata.json'

    def field(value):
        raw = value.encode()
        return len(raw).to_bytes(4, 'little') + raw

    import base64
    payload = (service.f.PUMP_CREATE_DISCRIMINATOR + field('Name') + field('SYM') + field(uri) + mint)
    encoded = base64.b64encode(payload).decode()
    logs = [
        'Program ' + service.f.PUMP_PROGRAM + ' invoke [1]',
        'Program data: ' + encoded,
        'Program ' + service.f.PUMP_PROGRAM + ' success',
    ]
    rows = [
        json.dumps({'id': 1, 'result': 7}),
        json.dumps({'params': {'subscription': 7, 'result': {'value': {'signature': 'sig', 'logs': logs, 'err': None}}}}),
    ]

    class WS:
        async def __aenter__(self): return self
        async def __aexit__(self, *exc): pass
        async def send(self, x): pass
        async def recv(self):
            if rows:
                return rows.pop(0)
            raise RuntimeError('done')
        def __aiter__(self): return self
        async def __anext__(self):
            try:
                return await self.recv()
            except RuntimeError:
                raise StopAsyncIteration

    monkeypatch.setattr(service.websockets, 'connect', lambda *a, **k: WS())
    events = []
    monkeypatch.setattr(service, 'emit', lambda event, level='INFO', **fields: events.append((event, fields)))
    q = queue.Queue(10)
    store = service.FieldStore(str(tmp_path / 'solana.sqlite'))
    src = service.SolanaLogsSource(q, store, 'wss://sol.example')
    asyncio.run(src.listen())
    cand = q.get_nowait()
    assert cand.source == 'solana-logs-ws'
    assert cand.metadata_ref == uri
    assert cand.received_ns and cand.queued_ns
    assert store.snapshot()['counters']['solana_admitted'] == 1
    connected = [fields for event, fields in events if event == 'feed_connected']
    assert connected == [dict(chain='solana', source='solana-logs-ws', endpoint='wss://sol.example',
                              status='connected')]
    store.db.close()


def test_startup_sources_logs_sanitized_rows(monkeypatch):
    events = []
    monkeypatch.setattr(service, 'emit', lambda event, level='INFO', **fields: events.append((event, fields)))
    src = SimpleNamespace(name='pumpdev', wss_url='wss://user:secret@example.com:443/ws?token=1')
    service.startup_sources([src])
    assert len(events) == 1 and events[0][0] == 'feed_sources'
    fields = events[0][1]
    assert fields['count'] == 1
    assert fields['sources'] == [dict(source='pumpdev', chain='solana', kind='websocket',
                                      status='starting', endpoint='wss://example.com:443')]
    assert 'secret' not in json.dumps(fields) and 'token=1' not in json.dumps(fields)

def test_declared_field_source_specs():
    shrine = bsc.Feed('shrine-bnb', None, None, None, service.root)
    assert [x for x in shrine.source_spec.signals] == [
        (service.f.KIND_TOKEN_EVENT, service.f.TRUST_CONFIRMED),
        (service.f.KIND_IMAGE, service.f.TRUST_HINT)]
    assert shrine.source_spec.binds_tokens

    pump = service.Source(None, None, 'wss://example.com', name='pumpdev')
    assert pump.source_spec.transport == 'websocket'

    grpc = service.SolanaGrpcSource(None, None, 'https://grpc.example', 'token')
    assert grpc.source_spec.transport == 'grpc' and grpc.source_spec.binds_tokens
    assert grpc.feed_fields()['endpoint'] == 'https://grpc.example'
    assert (service.f.KIND_IMAGE, service.f.TRUST_HINT) in pump.source_spec.signals
