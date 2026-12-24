from goal import score,window
import tempfile,unittest,json
from pathlib import Path
class GoalTest(unittest.TestCase):
    def test_threshold(self):
        def case(t):return {'race':dict(logo_end=t,ok=True)}
        self.assertEqual(score([case(100),case(300)],'race'),[2,2,1,200,200,300,False])
        self.assertFalse(score([case(200)],'race')[-1])
        self.assertEqual(score([case(10),{}],'race')[3],None)
        self.assertTrue(score([{},case(80),case(40)],'race')[-1])
        self.assertFalse(score([],'race')[-1])
    def test_window(self):
        with tempfile.TemporaryDirectory() as tmp:
            d=Path(tmp)
            p=d/'events.jsonl'
            p.write_text('')
            with self.assertRaises(ValueError):window(d)
            p.write_text(json.dumps({'kind':'subscription','end':5}))
            with self.assertRaises(ValueError):window(d)
if __name__=='__main__':unittest.main()
