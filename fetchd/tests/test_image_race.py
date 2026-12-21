import base64
import concurrent.futures as cf
import hashlib
import json
import sys
import threading
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'src'))
from image_race import ImageRace, gateway_reader, root

def cid(body):
    return 'b'+base64.b32encode(b'\x01\x55\x12\x20'+hashlib.sha256(body).digest()).decode().lower().rstrip('=')

A=b'\x89PNG\r\n\x1a\nA'
B=b'\x89PNG\r\n\x1a\nB'
M=json.dumps({'image':'ipfs://'+cid(A)}).encode()
data={cid(x):x for x in (A,B,M)}

@pytest.fixture
def broker(tmp_path):
    calls=[]
    def read(c,limit,timeout):
        calls.append(c)
        return data[c]
    race=ImageRace(read,tmp_path/'images.sqlite',speculative=1)
    yield race,calls
    race.close()

def test_wrong_hint_and_index(broker):
    race,calls=broker
    race.offer(cid(B))
    assert race.resolve(cid(M))[:3]==(cid(A),A,'metadata')
    assert race.resolve(cid(M))[:3]==(cid(A),A,'index')
    assert calls.count(cid(M))==1
    race.db.execute("UPDATE verified_images SET sha='bad'")
    assert race.resolve(cid(M))[:3]==(cid(A),A,'metadata')
    assert calls.count(cid(M))==2

@pytest.mark.parametrize('fail',[True,False])
def test_join_then_retry(broker,fail):
    race,calls=broker
    start=threading.Event()
    release=threading.Event()
    joined=threading.Event()
    old=race._start
    def track(*args):
        result=old(*args)
        if result[1]=='join_hint' and len(args)==3:joined.set()
        return result
    race._start=track
    def read(c,limit,timeout):
        calls.append(c)
        if c==cid(A) and calls.count(c)==1:
            start.set()
            assert release.wait(3)
            if fail:raise OSError
        return data[c]
    race.read=read
    assert race.offer(cid(A))=='start'
    assert start.wait(1)
    assert race.offer(cid(A))=='join_hint'
    assert race.offer(cid(B))=='busy'
    with cf.ThreadPoolExecutor(1) as pool:
        job=pool.submit(race.resolve,cid(M))
        try:assert joined.wait(1)
        finally:release.set()
        assert job.result()[1]==A
    assert calls.count(cid(A))==1+int(fail)

def test_reject_malformed(broker):
    race,calls=broker
    assert not root('ipfs://'+cid(A)+'/path')
    assert not root('https://example.org/?url=/ipfs/'+cid(A))
    assert race.offer('not-a-root')=='invalid'
    with pytest.raises(ValueError):gateway_reader('https://example.org')
    with pytest.raises(TimeoutError):race.resolve(cid(M),0)
    race.read=lambda c,*args:M if c==cid(M) else B
    with pytest.raises(ValueError):race.resolve(cid(M))
    assert not race.db.execute('select * from verified_images').fetchall()

def test_late_waiter_gets_same_download(broker):
    race,calls=broker
    release=threading.Event()
    started=threading.Event()
    def read(c,*args):
        calls.append(c)
        started.set()
        assert release.wait(2)
        return data[c]
    race.read=read
    with pytest.raises(TimeoutError):race.resolve(cid(M),.05)
    assert started.is_set()
    release.set()
    assert race.resolve(cid(M))[1]==A

def test_pipe_hint_is_never_authoritative(broker):
    from race_pipe import serve
    engine,_=broker
    rows=[]
    serve(engine,['{}',json.dumps({'image':cid(B)}),json.dumps({'meta':cid(M),'image':cid(B)})],rows.append)
    by_seq={r['seq']:r for r in rows}
    assert by_seq[1]['error']=='invalid'
    assert 'image' not in by_seq[2]
    assert by_seq[3]['image']==cid(A)
    assert by_seq[3]['sha256']==hashlib.sha256(A).hexdigest()
