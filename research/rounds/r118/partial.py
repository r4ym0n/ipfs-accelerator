"""Quality audit only, never combine interrupted subscriptions with complete windows."""
import sys,json,collections
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
from accept import report
p=Path(sys.argv[1])
raw=list(map(json.loads,(p/'events.jsonl').open()))
assert not any(x['kind']=='subscription' and 'end' in x for x in raw)
rows={x['token']:{'event':x} for x in raw if x['kind']=='chain'}
for x in raw:
    if x['kind']=='user':
        row=rows[x['token']]
        assert x['arm'] not in row and x['t0']==row['event']['t0']
        row[x['arm']]=x
for row in rows.values():
    if all(row.get(a,{}).get('ok') for a in ('base','race')):
        assert all(row['base'][k]==row['race'][k] for k in ('image','metadata_sha','logo_sha'))
print(json.dumps(dict(incomplete=True,observed=report(list(rows.values())))))
