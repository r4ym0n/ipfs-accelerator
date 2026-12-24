import tempfile
from pathlib import Path
import json
import unittest
from deploy.r141.replay import run


class ReplayTest(unittest.TestCase):
    def test_partition(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)
            rows=[dict(kind='head',t=1),dict(kind='ad',key='head',depth=0,t=2,
                  ctx_entry=True,protocol='8012',remove=False),
                  dict(kind='page',key='k',ad='head',t=3,mh=['a','b'])]
            events=[dict(kind='node',mode='pure',policy='uniform'),
                    dict(kind='probe',mh='a',t=4,age=1,done=5)]
            for key,t,mint in [('a',6,'1'),('a',6,'2'),('b',7,'3'),('b',3.5,'4'),('b',3,'5')]:
                events.append(dict(kind='chain',token=mint,t0=t,mh=key))
            for file,data in [('ads',rows),('events',events)]:
                (p/(file+'.jsonl')).write_text(''.join(json.dumps(r)+chr(10) for r in data))
            (p/'result.json').touch()
            g=run([p])['groups']['all']
            self.assertEqual((g['early'],g['selected'],g['ready'],g['unique_selected']), (4,2,2,1))
            self.assertEqual((g['other_key'],g['no_timely_page_probe']), (1,1))
            self.assertEqual(g['head_first'],5)

