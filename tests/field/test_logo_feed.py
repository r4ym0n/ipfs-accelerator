import asyncio
import queue
import threading
from unittest.mock import patch
import pytest
import logo
import service
import logo_feed
from aiohttp.test_utils import TestClient, TestServer

CID='QmZYmLms9sLo6GU6tcZAbBxQzffRPmzLarXwq3LPRftqGM'
CID2='QmdY2JwMcMLKGHF7ZwEXcMBqsaCzK3dJZSgrGnHYK12aeg'

def test_disabled(monkeypatch):
    monkeypatch.setenv('ACQ_LOGO_PREWARM_ENABLED','1')
    monkeypatch.setenv('LOGO_METADATA','0')
    assert logo_feed.configured() is None
    monkeypatch.setenv('LOGO_METADATA','1')
    monkeypatch.setenv('ACQ_LOGO_PREWARM_ENABLED','0')
    assert logo_feed.configured() is None

def test_admission(tmp_path,monkeypatch):
    monkeypatch.setenv('ACQ_LOGO_PREWARM_ENABLED','1')
    monkeypatch.setenv('LOGO_METADATA','1')
    q=queue.Queue(5)
    store=service.FieldStore(str(tmp_path/'f.db'))
    calls=[]
    store.logo_feed.offer=lambda cid,meta:calls.append((cid,meta)) or True
    for source,chain,meta,img in [('pumpdev','solana',CID,''),('bsc-flap','bsc',CID2,''),('bsc-shrine','bsc','',CID),('fourmeme','bsc','','https://static.four.meme/xyz')]:
        c=service.f.Candidate(source,chain,source,source,'',metadata_ref=meta,image_ref=img,seen_ms=1)
        assert store.admit(q,c)
        assert not store.admit(q,c)
    assert calls==[(CID,True),(CID2,True),(CID,False)]
    store.db.close()

def test_bounded():
    f=logo_feed.LogoFeed(30900)
    with patch.object(threading.Thread,'start'):
        assert f.offer(CID)
        assert not f.offer(CID)
        assert f.offer(CID,False)
        assert f.offer(CID2)
        assert f.offer(CID2,False)
        assert not f.offer('Qm'+'a'*44)
        assert not f.offer(CID+'/x')
    f.active.clear()
    with patch.object(threading.Thread,'start',side_effect=RuntimeError()):
        assert not f.offer(CID)
        assert not f.active

def test_budget_window():
    b=logo.PinBudget(2)
    with patch('logo.time.monotonic',side_effect=[0,2,59,60,61,62]):
        assert [b.take() for _ in range(6)]==[True,True,False,True,False,True]
    assert not logo.PinBudget(0).take()
    with pytest.raises(ValueError):logo.PinBudget(-1)

def test_budget_slow_and_failed():
    async def test():
        g=logo.Gateway('','',.001,rpm=0)
        calls=[]
        async def fetch(cid,src):
            calls.append(src)
            await asyncio.sleep(.01)
            if cid==CID2:raise ValueError('unavailable')
            return b'local'
        g.fetch=fetch
        assert await asyncio.wait_for(g.race(CID),1)==(b'local','kubo')
        assert await asyncio.wait_for(g.race(CID2),1)==(None,'none')
        assert calls==['kubo','kubo']
        assert not g.jobs
    asyncio.run(test())

def test_shared_pool_budget():
    async def test():
        g=logo.Gateway('','',rpm=1)
        app=g.app(.01)
        meta=next(r.handler.__self__ for r in app.router.routes() if 'metadata' in r.resource.canonical)
        async with TestClient(TestServer(app)):
            assert g.http is meta.http
            assert meta.budget.take()
            assert not g.budget.take()
        assert g.http.closed
    asyncio.run(test())
