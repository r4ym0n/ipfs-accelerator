import concurrent.futures as cf
import threading
import http_overlap
import pump_chain
import ws_user

def test_no_full_uri_in_default_event():
    uri=b'https://storage.googleapis.com/example/meta.json'
    data=pump_chain.CREATE+bytes(8)+len(uri).to_bytes(4,'little')+uri+bytes(128)
    event=pump_chain.decode(data)
    assert event['uri_kind']=='http' and 'ref' not in event
    assert pump_chain.decode(data,include_http=True)['ref']==uri.decode()

def test_http_reader_scope():
    for ref in ['http://storage.googleapis.com/foo','https://127.0.0.1/x',
                'https://storage.googleapis.com.example.org/foo',
                'https://storage.googleapis.com//example.org',
                'https://storage.googleapis.com/x?foo=bar','https://storage.googleapis.com/x#fragment']:
        assert http_overlap.target(ref) is None
    assert http_overlap.target('https://storage.googleapis.com/example/file').path=='/example/file'

def test_http_concurrent_only(monkeypatch):
    go=threading.Event()
    calls=[]
    def work(url,role):
        calls.append(role)
        go.wait(1)
        return b'done'
    monkeypatch.setattr(http_overlap,'fetch',work)
    with cf.ThreadPoolExecutor(2) as pool:
        broker=http_overlap.Flights(pool)
        a,joined=broker.start('example','meta')
        assert not joined
        b,joined=broker.start('example','meta')
        assert joined and a is b
        go.set()
        assert b.result()==b'done'
    assert not broker.active and calls==['meta']


def test_nested_logo_fields_and_mint_binding():
    from logo_sources import inspect
    from logo_page import image_hint
    cid='bafkreibwjuzzns6yf4wytfr5nk6vujb4yja4iejff2k76nshn2z5jkmiy4'
    assert inspect({'data':{'media':[{'logoUrl':'ipfs://'+cid}]}})['images']==[cid]
    assert inspect({'data':{'metadataUri':'ipfs://'+cid}})['images']==[]
    html=('https://images.pump.fun/coin-image/example?variant=80x80&amp;ipfs='+cid+'&amp;src=').encode()
    assert image_hint(html,'example')==cid
    assert image_hint(html,'other')==''
    assert image_hint(html.split(b'&amp;src')[0],'example')==''
