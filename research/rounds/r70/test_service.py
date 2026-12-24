import asyncio,json
import service
from service import root,Source
import queue
import pytest

CID='bafkreibwjuzzns6yf4wytfr5nk6vujb4yja4iejff2k76nshn2z5jkmiy4'

def test_only_root():
    assert root('https://example.org/ipfs/'+CID)==CID
    assert root('ipfs://'+CID+'/nested')==''
    assert root('https://example.org/?next=/ipfs/'+CID)==''
    assert root(None)==''
    assert root('ipfs://bad')==''

def test_live_filter(monkeypatch):
    mint='A'*40
    class Client:
        async def __aenter__(self):return self
        async def __aexit__(self,*args):pass
        async def send(self,msg):assert json.loads(msg)['method']=='subscribeNewToken'
        async def __aiter__(self):
            for v in [{'mint':mint,'uri':'https://example.org/metadata'}, {'data':{'mint':mint,'metadataUri':'ipfs://'+CID}}, {'mint':mint,'uri':'ipfs://'+CID}]:
                yield json.dumps(v)
    monkeypatch.setattr(service.websockets,'connect',lambda *a,**kw:Client())
    q=queue.Queue()
    s=service.f.Store(':memory:')
    try:
        asyncio.run(Source(q,s,'',None).listen())
        assert q.qsize()==1
        r=q.get()
        assert r.metadata_ref=='ipfs://'+CID and r.token==mint
    finally:s.db.close()
