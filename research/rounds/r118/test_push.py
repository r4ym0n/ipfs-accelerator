import asyncio,json,unittest
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
import push
from httpsleg import target,IMAGE,MORE_IMAGE
class Sock:
    async def __aenter__(self):return self
    async def __aexit__(self,*args):pass
    async def send(self,v):pass
    async def __aiter__(self):
        for url in ('http://127.0.0.1','ipfs://bafybeig4ixnfia6xo7uhwhgz3cap7prvq66q6oi7l3iulcx5wn2fj476qm','ipfs://bafybeig4ixnfia6xo7uhwhgz3cap7prvq66q6oi7l3iulcx5wn2fj476qm'):
            yield json.dumps(dict(mint='A'*44,uri=url))
class Tests(unittest.TestCase):
    def test_warm(self):
        events=[]
        with patch.object(push.websockets,'connect',return_value=Sock()),patch.object(push,'fetch',side_effect=[('image',),('image','digest')]) as get,ThreadPoolExecutor(1) as pool:
            asyncio.run(push.listen('local',pool,lambda **r:events.append(r)))
        self.assertEqual(get.call_count,2)
        self.assertEqual(events[-1]['sha'],'digest')
        self.assertEqual([x['kind'] for x in events],['feed','hint'])
    def test_host(self):
        target('https://static.datapi.jup.ag/i/p.png',IMAGE|MORE_IMAGE)
        with self.assertRaises(ValueError):target('https://static.datapi.jup.ag.example.com/i/p.png',IMAGE|MORE_IMAGE)
if __name__=='__main__':unittest.main()
