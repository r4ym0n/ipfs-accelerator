"""Summarize the isolated raw-CID flight replay without treating it as live feed data."""
import json
import statistics
import sys

for path in sys.argv[1:]:
    with open(path) as src:
        rows = [json.loads(line) for line in src if line.startswith('{"cid":')]
    print(path, len(rows), sum(r['valid'] for r in rows))
    for row in rows:
        print(row['cid'][:12],row.get('lead_ms'),row['flight'],row['winner'],row['ms'],
              row['task'].get('state'),row['task'].get('priority'),row.get('confirmed',{}).get('state'))
    times = [r['ms'] for r in rows if r['valid']]
    if times:
        print('median/max',statistics.median(times),max(times))
