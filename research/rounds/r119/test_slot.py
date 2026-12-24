import unittest, tempfile, json
from pathlib import Path
from analyze import series,summarize
class ClockTest(unittest.TestCase):
    def test_matched(self):
        rows=[dict(kind='node',arm=a,peers=1) for a in ['base','pool']]
        rows.extend([dict(kind='slot',slot=12,at=1.7),dict(kind='slot',slot=13,at=1.9),dict(kind='chain',slot=12,t0=2,token='m',meta='c'),dict(kind='feed_match',token='m',at=1.8,ready=300,ok=True),dict(kind='subscription',end=3)])
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'events.jsonl'
            p.write_text('\n'.join(map(json.dumps,rows)))
            result=list(series(p.parent))
            row=result[0][0]
            self.assertEqual((row['slot_gap'],row['log_minus_slot_ms'],row['lead_ms'],row['margin_ms'],row['phase']),(1,300,200,-100,'pending'))
            self.assertFalse(summarize(result)['groups']['near_slot']['race']['passed'])
            p.write_text('\n'.join(map(json.dumps,rows[:-1])))
            with self.assertRaises(ValueError):list(series(p.parent))
if __name__=='__main__':unittest.main()
