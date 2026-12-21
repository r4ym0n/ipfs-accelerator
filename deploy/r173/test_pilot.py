import unittest,asyncio,time,hashlib
from unittest.mock import patch
from pilot import Cache,Pilot,evidence,decode,watch
from dag import validate
import base64

class Tests(unittest.IsolatedAsyncioTestCase):
    async def test_shared(self):
        cache=Cache()
        calls=[]
        async def make():
            calls.append(1)
            await asyncio.sleep(.01)
            return {'trusted':True,'body':b'a'}
        a,b=await asyncio.gather(cache.get('a',make),cache.get('a',make))
        self.assertEqual((a[1],b[1]),('cold','join'))
        self.assertEqual((await cache.get('a',make))[1],'hit')
        self.assertEqual(len(calls),1)
    async def test_untrusted(self):
        cache=Cache()
        await cache.get('x',lambda:asyncio.sleep(0,result={'body':b'bad'}))
        self.assertFalse(cache.items)
    def test_guard(self):
        self.assertEqual(evidence({'address_present':True},'/x',12,'id'),'conflict')
        self.assertEqual(evidence({'digest':'z'},'/x',12,'id'),'conflict')
        self.assertEqual(evidence({'id_match':True},'/x',12,'id'),'candidate')
        self.assertEqual(evidence({'bound':True},'/x',12,'addr'),'confirmed')
    async def test_reorg(self):
        p=Pilot()
        ev=dict(address=watch.FOUR,topics=[watch.FT],data='0x'+'00'*256,blockHash='b',logIndex='i',removed=True)
        _,token,_=decode(ev)
        p.active[token]='b:i'
        p.bound[token]=b'x'
        p.on_log(ev,time.monotonic())
        self.assertFalse(p.bound)
    async def test_binding(self):
        p=Pilot()
        async def grab(*args):return {'trusted':True},b'x'
        p.image=grab
        a=({'id_match':True,'digest':'a'},'/a')
        for target in ('a','b'):
            b=({'bound':True,'digest':target},'/'+target)
            with patch('pilot.watch.lookup',side_effect=[a,b]):
                out={}
                body=await p.four(time.monotonic()-80,'a',12,out)
                self.assertEqual(body==b'x',target=='a')
    def test_stop_reason(self):
        import reader,io,json,contextlib
        out=io.StringIO()
        with patch.object(reader,'blocked',set()),contextlib.redirect_stdout(out):
            reader.stop_source('example.org',404,'meta')
            self.assertFalse(reader.blocked)
            reader.stop_source('example.org',429,'meta')
            self.assertIn('example.org',reader.blocked)
        record=json.loads(out.getvalue())
        self.assertEqual((record['kind'],record['stage'],record['status']),('source_stop','meta',429))
    def test_dag(self):
        body=b'123'
        root=b'\x0a\x09\x08\x02\x12\x03123\x18\x03'
        c='b'+base64.b32encode(b'\x01\x70\x12\x20'+hashlib.sha256(root).digest()).decode().lower().strip('=')
        self.assertTrue(validate(c,root,body))
        self.assertFalse(validate(c,root,b'345'))
if __name__=='__main__':unittest.main()
