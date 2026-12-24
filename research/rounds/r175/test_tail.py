from tail import summarize

def test_deadlines():
    rows = {1:dict(available=3000),2:dict(available=10000,image=dict(decoded=3200),path_ms=100),
            3:dict(reason='no_metadata'),4:dict(available=6000,image=dict(decoded=200))}
    d=summarize(range(1,6),rows)
    assert d['unresolved']=={500:5,1000:5,3000:4,10000:2}
    assert d['failed']==2 and d['excess_seconds']==24
    assert d['percentiles']==[10000,None,None]
    assert d['tail3']==dict(after_path=1,post_decode=1,no_metadata=1,missing=1)

def test_empty():
    assert summarize([], {})['percentiles']==[]
