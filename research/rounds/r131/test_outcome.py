import unittest
from outcome import classify
class Outcomes(unittest.TestCase):
    def test_order(self):
        e={'event':dict(token='m',t0=5),'race':dict(ok=True,logo_end=400,image='x',logo_sha='y')}
        h=dict(image='x',sha='y',done=4.75)
        r=classify(h,e,3,4.5)
        self.assertTrue(r['ready_before_user'])
        self.assertFalse(r['ready_before_hint'])
        self.assertTrue(r['before_hint'])
        h['done']=5
        self.assertFalse(classify(h,e,3,4.5)['ready_before_user'])
        h['sha']='other'
        with self.assertRaises(ValueError):classify(h,e,3,4.5)
    def test_miss(self):
        e={'event':dict(token='m',t0=5)}
        self.assertFalse(classify(None,e,2,4)['matched'])
        self.assertFalse(classify(dict(done=2),e,1,3)['confirmed'])
if __name__=='__main__':unittest.main()
