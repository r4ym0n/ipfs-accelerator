import unittest
from accept import stats
from httpsleg import target,META
class Tests(unittest.TestCase):
    def test_full(self):
        s=stats([1,2,3,float('inf')])
        self.assertEqual((s['coverage'],s['p50'],s['p95'],s['success95']),(.75,2.5,None,3))
        self.assertFalse(stats([200])['passed'])
        self.assertFalse(stats([])['passed'])
        self.assertFalse(stats([1,float('inf')])['passed'])
        self.assertTrue(stats([199.999])['passed'])
    def test_url(self):
        self.assertEqual(target('https://meta.uxento.io/a/b',META).hostname,'meta.uxento.io')
        for s in ['http://j7m.io/a','https://j7m.io.evil.example/a','https://j7m.io/../a','https://j7m.io//a','https://127.0.0.1/a','https://j7m.io/a?b','https://j7m.io/a#b','https://j7m.io@localhost/a']:
            with self.assertRaises(ValueError):target(s,META)
if __name__=='__main__':unittest.main()
