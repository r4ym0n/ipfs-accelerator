from stats import *
d=Path(sys.argv[1])
events=read(d/'events.jsonl')
for mode in ['tcp','quic','wss']:
    records=read(d/mode/'peer.jsonl')
    rows=[x for x in events if x['mode']==mode]
    assert len(set(x['cid'] for x in rows))==len(rows)==6
    print(mode,[x['ms'] if x['status']=='ok' else x['status'] for x in rows],pct([x['ms'] for x in rows if x['status']=='ok']),Counter(r['result'] for r in records if 'result' in r),set(r['ip'] for r in records if r.get('ip')))
