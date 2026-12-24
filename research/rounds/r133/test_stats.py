from summarize import digest,evaluate
import unittest
cid='bafybeig4ixnfia6xo7uhwhgz3cap7prvq66q6oi7l3iulcx5wn2fj476qm'
class Test(unittest.TestCase):
    def test_first(self):
        x=dict(group='front',t=1,done=2,mh='a',image=cid)
        for ts,expected in [(1,0),(2,0),(3,1)]:
            r=evaluate([x,dict(x,t=4)],{'a':[(ts,'x',digest(cid)),(6,'y',digest(cid))]})
            self.assertEqual(r['groups']['front']['tested'],1)
            self.assertEqual(r['groups']['front']['early'],expected)
        self.assertEqual(evaluate([x],{'a':[(3,'x','unknown')]})['matches'],[])
if __name__=='__main__':unittest.main()
