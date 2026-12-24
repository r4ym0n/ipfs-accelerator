"""Compare paired endpoint reads, including missing and unsupported events."""
import json,sys
from collections import Counter
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r152'))
from report import score

d=Path(sys.argv[1])
rows=[json.loads(x) for x in (d/'events.jsonl').read_text().splitlines()]
for arm in 'AB':
    assert sorted(r['token'] for r in rows if r.get('arm')==arm)==sorted(
        r['token'] for r in rows if 'arm' not in r and r['meta'])
result=score([str(d/'events.jsonl')])
reads=[json.loads(x) for x in (d/'reads.jsonl').read_text().splitlines()]
result['gateway']={k:Counter(x[k] for x in reads) for k in ('flight','winner','fetch_status')}
result['partial_joins']=sum(x['written']>0 for x in reads)
(d/'summary.json').write_text(json.dumps(result,indent=2)+'\n')
print(result['kinds'],result['all'],result['gateway'],result['partial_joins'])
print('first image',result['first_image']['A']['n'],result['first_image']['A']['p50'],result['first_image']['B']['p50'])
assert result['all']['conflict']==0
