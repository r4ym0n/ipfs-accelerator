"""Check completeness and resource growth, splitting five-second outcomes by half hour."""
import json,collections,sys,statistics
from pathlib import Path
root=Path(sys.argv[1])
lines=[json.loads(l) for l in open(root/'events.jsonl') if l.endswith('\n')]
records={x['key']:x for x in lines if x['kind']=='result'}
removed={x['key'] for x in lines if x['kind']=='removed'}
events=[x for x in lines if x['kind']=='event' and x['key'] not in removed]
start=next(x['ts'] for x in lines if x['kind']=='start')
def ok(x):
    return x.get('stage')=='done' and x['ms']<=5000
print('events/results',len(events),len(records),'done',lines[-1]['kind'],'disconnects',sum(x['kind']=='disconnect' for x in lines))
for k in range(4):
    part=[records.get(x['key'],{}) for x in events if k*1800<=x['ts']-start<(k+1)*1800]
    if not part:continue
    pairs=collections.Counter(''.join(a for a in 'AB' if ok(r.get(a,{}))) or '-' for r in part)
    print('segment',k+1,'count',len(part),dict(pairs))
resources=[json.loads(l) for l in open(root/'resource.jsonl') if l.endswith('\n')]
print('resource samples',len(resources),'free_mb_min',min(r['free_mb'] for r in resources),'span_sec',round(resources[-1]['time']-resources[0]['time']))
for name in ['engine','container','A','B','client']:
    series=[r[name] for r in resources if name in r]
    if not series:continue
    if name=='container':
        print('container init pids',len({r['init'] for r in series}),'first/last',series[0]['stats'],series[-1]['stats'])
        continue
    print(name,'pids',len({r['pid'] for r in series}),'first/last/peak',{k:[series[0][k],series[-1][k],max(r[k] for r in series)] for k in ('rss_kb','fd','threads')})
stats=collections.Counter()
for f in root.glob('*/engine.log'):
    for l in open(f):
        try:x=json.loads(l)
        except ValueError:continue
        if x.get('msg')=='gateway_read':
            stats['read']+=1
            stats['write_errors']+=int(x.get('write_failed',False))
        if x.get('msg')=='gateway_reject':stats[x['reason']]+=1
        if x.get('msg')=='gateway_fallback' and x['result'] not in ('root_present','disabled','busy'):
            stats['external']+=1
            if x.get('leaf'):stats['leaf_'+x['result']]+=1
print('traffic',dict(stats))
