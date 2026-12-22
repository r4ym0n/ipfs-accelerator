import json
import queue
from types import SimpleNamespace

import bsc
import service

f = service.f
ROOT = 'QmZYmLms9sLo6GU6tcZAbBxQzffRPmzLarXwq3LPRftqGM'
CHILD = 'QmUqe5qhMvMZkGBxRLLNX1fiQGDHn8rdfAPtipL9GbLXxz'
REF = 'ipfs://' + ROOT + '/logo%201.png'


def test_named_image_switch_and_siblings(monkeypatch):
    monkeypatch.delenv('ENABLE_UNIXFS_PATHS', raising=False)
    assert not f.image_path_ref(REF)
    monkeypatch.setenv('ENABLE_UNIXFS_PATHS','1')
    assert f.image_path_ref('https://example.invalid/ipfs/'+ROOT+'/logo 1.png?x=1') == REF
    assert f.image_key(REF) != f.image_key(REF+'2')
    assert f.image_key(REF) != f.image_key(ROOT)
    for s in ['../a','a//b','x/%2f','x/%2e%2e','x/%5c','x/%252f','a/b/c/d/e']:
        assert not f.image_path_ref('ipfs://'+ROOT+'/'+s)


def test_bsc_direct_image_path(tmp_path, monkeypatch):
    monkeypatch.setenv('ENABLE_UNIXFS_PATHS','1')
    q = queue.Queue(2)
    store = service.FieldStore(str(tmp_path/'db'))
    feed = bsc.Feed('bsc',None,q,store,None,service.root)
    token = '0x' + '1'*40
    feed.admit(f.Candidate('fourmeme','bsc',token,token,'',image_ref=REF))
    assert q.get_nowait().image_ref == REF
    store.db.close()


def test_no_success_for_missing_file_even_after_prior_hit(monkeypatch):
    monkeypatch.setenv('ENABLE_UNIXFS_PATHS','1')
    record = []
    store = SimpleNamespace(incr=lambda *args:None, image_row=lambda k:('ok', ROOT, 123),
        image_done=lambda k,status,**kw:record.append(status), token_done=lambda *a,**kw:None)
    args = SimpleNamespace(ipfs_api='unix:///local', accelerator_socket='engine',retry_fast=[1],retry_max=1)
    proc = service.Processor(args,store)
    monkeypatch.setattr(f,'ipfs_present',lambda *a:True)
    monkeypatch.setattr(f,'ipfs_block_size',lambda *a:42)
    monkeypatch.setattr(f,'ipfs_api',lambda *a,**kw:b'{}')
    def missing(path, target, *args):
        if target=='/v1/resolve-path':
            return json.dumps(dict(Child=CHILD,Directories=[ROOT])).encode()
        assert 'cat?' in target and 'offline=true' in target
        raise OSError('missing block')
    monkeypatch.setattr(f,'unix_post',missing)
    assert not proc.process(f.Candidate('flap','bsc','a','a','',image_ref=REF))
    assert record==['failed']
