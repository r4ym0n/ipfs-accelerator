import unittest
from audit import decide
from live import cid
class Check(unittest.TestCase):
    def test_binding(self):
        e={'event':'a'}
        r={'token':'a','id':{'id_match':True,'digest':'img'},'full':{'done':1}}
        good={'bound':True,'digest':'img'}
        self.assertEqual(decide(e,r,good),'confirmed')
        self.assertEqual(decide(e,r,{}),'pending')
        self.assertEqual(decide(e,r,dict(good,digest='other')),'conflict')
        self.assertEqual(decide(e,dict(r,token='b'),good),'unavailable')
        self.assertEqual(decide(e,dict(r,full={}),good),'no_bytes')
        r['id']['address_present']=True
        self.assertEqual(decide(e,r,good),'conflict')
        r['id']['id_match']=False
        self.assertEqual(decide(e,r,good),'unavailable')

    def test_extract_without_fetching_untrusted_host(self):
        root='bafkreibtyxec5n7rqicizbnuftj6jzx2yza2uvt5jz4ocr7mgxplm4rdcu'
        self.assertEqual(cid('https://example.org/ipfs/'+root),root)
        self.assertFalse(cid('https://example.org/ipfs/'+root+'/2.json'))
    def test_candidate_guard(self):
        from unittest.mock import patch
        import watch,time,json
        with patch('watch.PREFETCH',True),patch('watch.http.client.HTTPSConnection') as h:
            response=h.return_value.getresponse.return_value
            response.status=200
            response.length=0
            for address,path,ok in [('', '/a.jpg',True),('0xother','/a.jpg',False),('','/../a',False),('','https://example.org/a',False)]:
                response.read.return_value=json.dumps({'data':dict(id='21',image=path,address=address)}).encode()
                row,ref=watch.lookup(time.monotonic(),'0xtoken',21,'id')
                self.assertEqual(bool(ref),ok)
                if ok:self.assertTrue(row['id_match'])
    def test_single_image(self):
        import watch,time
        from unittest.mock import patch
        watch.images.clear()
        with patch('watch.fetch',return_value=({'done':1,'n':100,'sha':'digest'},None,None)) as f:
            watch.prefetch(time.monotonic(),'/a.png')
            x=watch.prefetch(time.monotonic(),'/a.png')
            self.assertTrue(x[0]['shared'])
            self.assertEqual(f.call_count,1)
if __name__=='__main__':unittest.main()
