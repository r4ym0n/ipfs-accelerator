"""Split the dual-chain ledger. Gateway counters remain shared."""
import json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r152'))
from report import score
d=Path(sys.argv[1])
rows=[json.loads(line) for line in (d/'events.jsonl').read_text().splitlines()]
for name in ['solana','bsc']:
    out=d/(name+'.jsonl')
    subset=[r for r in rows if r['token'].startswith('0x')==(name=='bsc')]
    out.write_text(''.join(json.dumps(r)+'\n' for r in subset))
    for arm in 'AB':
        assert sorted(r['token'] for r in subset if r.get('arm')==arm)==sorted(
            r['token'] for r in subset if 'arm' not in r and r['meta'])
    result=score([str(out)])
    (d/(name+'.json')).write_text(json.dumps(result,indent=2)+'\n')
    print(name,result['kinds'],result['all'])
    assert result['all']['conflict']==0
