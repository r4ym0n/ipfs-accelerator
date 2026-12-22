import unittest,json,hashlib
from unittest.mock import Mock
import probe
cid='bafybeig4ixnfia6xo7uhwhgz3cap7prvq66q6oi7l3iulcx5wn2fj476qm'
data=json.dumps(dict(name='x',symbol='x',image='ipfs://'+cid)).encode()
class Test(unittest.TestCase):
    def test_raw(self):
        self.assertEqual(probe.classify(data),('raw_token_ipfs',cid))
        self.assertEqual(probe.classify(b'{"image":"anything"}'),('other',None))
    def test_pb(self):
        unix=b'\x08\x02\x12'+bytes([len(data)])+data
        block=b'\x0a'+bytes([len(unix)])+unix
        self.assertEqual(probe.classify(block),('pb_token_ipfs',cid))
        self.assertIsNone(probe.classify(block+b'\x12\x00')[1])
    def test_partial(self):
        h=Mock();r=h.getresponse.return_value
        r.status=206;r.read.return_value=data
        key='1220'+hashlib.sha256(data+b'junk').hexdigest()
        self.assertNotIn('image',probe.test(h,key,'a',0))
        key='1220'+hashlib.sha256(data).hexdigest()
        self.assertEqual(probe.test(h,key,'b',0)['image'],cid)
    def test_metadata_callback(self):
        h=Mock();r=h.getresponse.return_value
        r.status=206;r.read.return_value=data
        key='1220'+hashlib.sha256(data).hexdigest()
        sink=Mock()
        self.assertEqual(probe.test(h,key,'b',0,metadata=sink)['image'],cid)
        sink.offer.assert_called_once_with('raw_token_ipfs',bytes.fromhex(key),data)
if __name__=='__main__':unittest.main()
