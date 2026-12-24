"""Join observations within one completed window. Slot WS and log WS share a provider."""
import sys,json,math,statistics,collections,csv
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r114'))
from accept import window,report,run
def pct(ts):
    if not ts:return []
    x=sorted(ts)
    return [len(x),*[round(v,2) for v in (x[0],statistics.median(x),x[math.ceil(.95*len(x))-1],x[-1])]]
def series(d):
    raw=list(map(json.loads,(d/'events.jsonl').read_text().splitlines()))
    slots={}
    feeds={}
    for r in raw:
        if r['kind']=='slot':slots.setdefault(r['slot'],r['at'])
        if r['kind']=='feed_match':feeds[r['token']]=r
    if not slots:raise ValueError('slot stream missing')
    for x in window(d):
        e=x['event'];t=e['t0'];f=feeds.get(e['token'])
        slot=e['slot'];s=slots.get(slot)
        prev=max((k for k,v in slots.items() if v<=t),default=None)
        row=dict(window=d.name,slot=slot,slot_gap=prev-slot if prev is not None else None,log_minus_slot_ms=round((t-s)*1000,2) if s is not None else None,
                 lead_ms=None,ready_ms=None,margin_ms=None,phase='unmatched' if e['meta'] else 'other')
        if f:
            lead=(t-f['at'])*1000
            duration=f['ready'] if f['ok'] else None
            if duration is not None and x.get('race',{}).get('ok') and f.get('image')!=x['race']['image']:raise ValueError('image mismatch')
            row.update(lead_ms=round(lead,2),ready_ms=duration,margin_ms=round(lead-duration,2) if duration is not None else None,phase='late' if lead<=0 else 'unknown' if duration is None else 'ready' if duration<=lead else 'pending')
        yield row,x
def summarize(entries):
    s={}
    for k in ['slot_gap','log_minus_slot_ms','lead_ms','ready_ms','margin_ms']:
        s[k]=pct([z[k] for z,r in entries if z[k] is not None])
    s['early']=sum((z['lead_ms'] or 0)>0 for z,r in entries)
    s['ready_lt200']=sum(z['ready_ms'] is not None and z['ready_ms']<200 for z,r in entries)
    groups=collections.defaultdict(list)
    for z,r in entries:
        groups[z['phase']].append(r)
        if z['lead_ms'] is not None:groups['lead_le500' if z['lead_ms']<=500 else 'lead_gt500'].append(r)
        if z['slot_gap'] is not None and abs(z['slot_gap'])<=1:groups['near_slot'].append(r)
    s['groups']={k:report(v) for k,v in groups.items()}
    return s
if __name__=='__main__':
    paths=list(map(Path,sys.argv[1:]))
    entries={p.name:list(series(p)) for p in paths}
    entries['combined']=sum(entries.values(),[])
    scores=run(paths)
    data={k:summarize(v) for k,v in entries.items()}
    for k,v in data.items():
        print(k,{a:b for a,b in v.items() if a!='groups'})
    for k,v in data['combined']['groups'].items():
        print(k,*(tuple(v[a][f] for f in ['n','ok','lt200','p50','success95']) for a in ('base','race')))
    folder=paths[0].parent
    (folder/'timing.json').write_text(json.dumps(data,indent=2))
    (folder/'score.json').write_text(json.dumps(scores,indent=2))
    print(scores['all'])
