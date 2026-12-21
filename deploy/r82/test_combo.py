from combo import Trial,reader78
from live81 import bindings
def field(k,data):return bytes([k<<3|2,len(data)])+data
def test_binding():
    mint=b'1'*44
    root=b'Qm'+b'a'*44
    v=field(1,field(2,mint))+field(5,b'ipfs://'+root)
    for path in [(5,8,10),(5,7,1,1,1,1)]:
        b=v
        for tag in reversed(path):b=field(tag,b)
        assert list(bindings(b))==[(mint.decode(),root.decode(),'.'.join(map(str,path)))]
class Sink:
    def __init__(self):self.calls=[]
    def offer(self,c,meta=True):
        self.calls.append((c,meta))
        return True
def setup_trial():
    logs=[]
    trial=Trial([({},'',str(i)) for i in range(3)],lambda **e:logs.append(e),None)
    trial.warm=[Sink() for _ in range(3)]
    return trial,logs
def test_roles():
    t,_=setup_trial()
    assert [t.roles(c)['demand'] for c in 'abcda']==[0,1,2,0,0]
    assert len(set(t.roles('c').values()))==3
def test_early_and_dedupe():
    t,logs=setup_trial()
    for _ in range(2):t.board(kind='new',token='one',image='i',t0=3)
    assert not t.used
    t.pump('one','c',4)
    t.pump('one','c',4)
    assert [w.calls for w in t.warm]==[[],[('c',True)],[('c',True),('i',False)]]
    assert logs[-1]['status']=='launch'
def test_skip_late_or_stale():
    for state,stamp in [('late',5),('expired',10)]:
        t,logs=setup_trial()
        t.chain['x']=dict(t0=4,meta='c')
        reader78.flags['x']=True
        try:t.board(kind='new',token='x',t0=stamp,image='i')
        finally:reader78.flags.pop('x')
        assert logs[-1]['status']==state and not any(w.calls for w in t.warm)
