import unittest
from join import mh,match
CID='bafybeig4ixnfia6xo7uhwhgz3cap7prvq66q6oi7l3iulcx5wn2fj476qm'
class Link(unittest.TestCase):
    def test_no_backdating(self):
        raw=[dict(kind='ad',key='k',depth=1,remove=False,t=2),dict(kind='page',ad='k',page=0,mh=[mh(CID)],t=5),dict(kind='feed_match',token='m',at=3)]
        rows=[dict(event=dict(token='m',t0=4,meta=CID),race=dict(ok=True,logo_end=200,metadata_end=150,image=CID))]
        out=match(rows,raw)
        self.assertEqual(len(out),2)
        self.assertEqual(out[0]['vs_chain'],-1000)
        self.assertEqual(out[1]['vs_pump'],-2000)
        self.assertFalse(out[1]['direct'])
        self.assertFalse(out[1]['fast'])
        raw[0]['remove']=True
        self.assertFalse(match(rows,raw)[0]['found'])
    def test_unknown_image(self):
        rows=[dict(event=dict(token='m',t0=4,meta=CID),race=dict(ok=False,image=CID))]
        self.assertEqual(len(match(rows,[])),1)
if __name__=='__main__':unittest.main()
