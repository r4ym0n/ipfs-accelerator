import concurrent.futures as cf,time
import race
from loop import qualifies
def test_cross(monkeypatch):
    def reply(addr,c,meta,end):
        if meta:
            if addr=='pool':raise ValueError()
            assert c=='root'
            return 'image','a',11,'local_root'
        assert c=='image'
        if addr=='warm':raise TimeoutError()
        return 'image','b',22,'start'
    monkeypatch.setattr(race,'fetch',reply)
    out={}
    with cf.ThreadPoolExecutor(4) as p:
        race.race(p,dict(warm='warm',pool='pool'),dict(t0=time.time(),token='a',meta='root'),out.update)
    assert out['ok'] and out['metadata_winner']=='warm' and out['logo_winner']=='pool'
def test_miss(monkeypatch):
    def reply(*args):raise TimeoutError()
    monkeypatch.setattr(race,'fetch',reply)
    out={}
    with cf.ThreadPoolExecutor(2) as p:
        race.race(p,dict(warm='warm',pool='pool'),dict(t0=time.time(),token='a',meta='root'),out.update)
    assert not out['ok'] and out['step']=='metadata' and 'image' not in out
def test_threshold():
    s=dict(race=[32,20,30,31,31,32,180,1200],base=[32,10,30,31,31,32,331,1100],conflicts=0)
    s['first_meta']=dict(race=s['race'])
    assert qualifies(s)
    s['race'][6]=200
    assert not qualifies(s)
    s['race']=[32,0,0,0,0,0]
    assert not qualifies(s)
