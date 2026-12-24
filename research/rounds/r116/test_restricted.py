import unittest
from unittest.mock import patch
import httpsleg as h,time
class Test(unittest.TestCase):
    def test_refused(self):
        for u in ('https://127.0.0.1/a','https://m.rapidlaunch.io@localhost/b','https://example.org/a','http://api.vortexdeployer.com/a','https://m.rapidlaunch.io/a?b=1','https://m.rapidlaunch.io/../a'):
            with self.assertRaises(ValueError):h.target(u,h.META|h.MORE)
    def test_dns(self):
        with patch.object(h.socket,'getaddrinfo',return_value=[(0,0,0,0,('127.0.0.1',443))]),patch.object(h.socket,'create_connection') as dial:
            with self.assertRaises(ValueError):h.TLS('m.rapidlaunch.io').connect()
            dial.assert_not_called()
    def test_retry(self):
        for err,n in [('404',2),('403',1),('429',1)]:
            with patch.object(h,'get',side_effect=ValueError(err)) as get,patch.object(h.time,'sleep'):
                h.read('race',{},dict(token='example',t0=time.time(),ref='https://j7m.io/a'),lambda **k:None)
                self.assertEqual(get.call_count,n)
if __name__=='__main__':unittest.main()
