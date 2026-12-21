import unittest, time, json
from unittest.mock import patch,Mock
import httpsleg as h
class Test(unittest.TestCase):
    def test_match(self):
        for a,dest,expected in [('base',h.predict['j7m.io'],False),('race',h.predict['j7m.io'],True),('race','pbs.twimg.com',False)]:
            ref='https://'+dest+'/i.jpg'
            data=json.dumps({'image':ref}).encode()
            logs=[]
            conn=Mock()
            with patch.object(h,'open_image',return_value=conn),patch.object(h,'get',side_effect=[data,b'abc']) as get,patch.object(h.service.f,'looks_like_image',return_value=True):
                h.read(a,{},dict(t0=time.time(),token='test',ref='https://j7m.io/a'),lambda **x:logs.append(x))
                self.assertTrue(logs[0]['ok'])
                self.assertEqual(bool(logs[0].get('tls_used')),expected)
                self.assertEqual(get.call_count,2)
                self.assertEqual(get.call_args.args[0].hostname,dest)
                self.assertIs(get.call_args.args[-1],conn if expected else None)
    def test_failure(self):
        with patch.object(h,'open_image',return_value=None),patch.object(h,'get',side_effect=ValueError('403')) as get:
            h.read('race',{},dict(t0=time.time(),token='t',ref='https://j7m.io/a'),lambda **k:None)
            self.assertEqual(get.call_count,1)
if __name__=='__main__':unittest.main()
