from light import Route
def test_alternation():
    r=Route()
    assert r.hint('one','m1')==(0,'offer')
    assert r.hint('two','m1')==(0,'duplicate')
    assert r.side('m2')==1
    r.tokens.add('x')
    assert r.hint('x','m2')==(1,'late')
    assert r.side('m3')==0
    assert r.side('m1')==0
