import json,collections,sys
from pathlib import Path
rows=[r for r in map(json.loads,open(Path(sys.argv[1])/'events.jsonl')) if r['kind']=='result']
print('A misses, B winners',dict(collections.Counter((x['A']['stage'],x['B']['meta'].get('winner'),x['B']['image'].get('winner')) for x in rows if 'A' in x and x['A']['stage']!='done' and x['B']['stage']=='done')))
print('pairs B faster/slower',dict(collections.Counter('faster' if x['B']['ms']<x['A']['ms'] else 'slower' for x in rows if 'A' in x and x['A']['stage']==x['B']['stage']=='done')))
print('B >3s',[(round(x['B']['meta']['end']),round(x['B']['image']['end']),x['B']['image']['size'],x['B']['codec']) for x in rows if 'B' in x and x['B']['stage']=='done' and x['B']['ms']>3000])
