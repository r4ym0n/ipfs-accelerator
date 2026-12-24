from bindings61 import bindings
from direct61 import direct
import json

def test_binding_scope():
    m='A'*44
    c='Qm'+'B'*44
    item={'token_mint':m,'imageUri':'ipfs://'+c}
    assert list(bindings({'data':json.dumps([item])}))==[(m,c)]
    assert not list(bindings([{'mint':m},{'image':c}]))
    assert not list(bindings(dict(item,mint='C'*44)))
    assert not list(bindings(dict(item,logo='other')))
    for ref in ('https://example.org/ipfs/'+c+'/icon.png','https://example.org/?ref=/ipfs/'+c):
        assert list(bindings({'mint':m,'image':ref}))==[(m,'')]

def test_image_only(monkeypatch):
    import direct61
    import time
    requests=[];result=[]
    class Client:
        def __init__(self,*a,**kw):pass
        def request(self,method,path):requests.append((method,path))
        def getresponse(self):return self
        status=200
        length=9
        data=b'\x89PNG\r\n\x1a\nX'
        def read(self,n):
            b,self.data=self.data[:n],self.data[n:]
            return b
        def close(self):pass
    monkeypatch.setattr(direct61.http.client,'HTTPConnection',Client)
    monkeypatch.setattr(direct61.fetchd,'looks_like_image',lambda b:len(b)==9)
    direct('http://localhost',time.time(),'mint','image',0,lambda **r:result.append(r))
    assert requests==[('GET','/ipfs/image')]
    assert result[0]['ok'] and 'metadata_start' not in result[0]
