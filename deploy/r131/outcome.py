import collections,json,sys,statistics,csv
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r125'))
from join import index,mh,window
def classify(x,event,at,feed):
    r=event.get('race',{})
    item=dict(mint=event['event']['token'],eligible=at is not None,matched=bool(x),before_hint=False,ready_before_hint=False,ready_before_user=False,confirmed=False,original_fast=bool(r.get('ok') and r['logo_end']<200))
    t=event['event']['t0']
    if at is not None:
        item.update(page_lead_ms=round((t-at)*1000,2),before_hint=bool(feed and at<feed))
    if not x:return item
    item['kind']=x.get('kind',x.get('error','other'))
    if x.get('done') and r.get('ok'):
        if x['image']!=r['image'] or x['sha']!=r['logo_sha']:raise ValueError('image mismatch')
        item.update(confirmed=True,ready_before_hint=bool(feed and x['done']<feed),ready_before_user=x['done']<t,user_lead_ms=round(1000*(t-x['done']),2),hint_lead_ms=round(1000*(feed-x['done']),2) if feed else None)
    return item
def audit(d):
    live=list(map(json.loads,(d.parent/'live.jsonl').read_text().splitlines()))
    ads=list(map(json.loads,(d.parent/'ads.jsonl').read_text().splitlines()))
    assert live[-1].get('end') and ads[-1]['kind']=='end'
    candidates={x['mh']:x for x in live if 'mh' in x}
    assert len(candidates)==live[-1]['count']
    hits,_=index(ads)
    print('interval',round(live[-1]['end']-live[0]['start'],2),'halt',live[-1]['halted'],'unique',len(hits),'first10',sum(v[4]<10 for v in hits.values()),'sampled',len(candidates))
    print('kind',collections.Counter(x.get('kind',x.get('status')) for x in candidates.values()))
    print('status',collections.Counter(x.get('status') for x in candidates.values()))
    done=[x for x in candidates.values() if x.get('done')]
    print('verified',sum(bool(x.get('verified')) for x in candidates.values()),'with_link',sum(bool(x.get('image')) for x in candidates.values()),'done',len(done),'probe_bytes',sum(x.get('read',0) for x in candidates.values()),'logo_bytes',sum(x['size'] for x in done))
    for k,ts in [('probe_ms',[x['ms'] for x in candidates.values()]),('page_to_done_ms',[(x['done']-hits[x['mh']][0])*1000 for x in done])]:
        if ts:print(k,round(statistics.median(ts),2),round(max(ts),2))
    feed={x['token']:x['at'] for x in map(json.loads,(d/'events.jsonl').read_text().splitlines()) if x['kind']=='feed_match'}
    users=sorted(window(d),key=lambda e:e['event']['t0'])
    first={};out=[]
    for event in users:
        e=event['event']
        if not e['meta']:continue
        key=mh(e['meta'])
        hit=hits.get(key)
        r=classify(candidates.get(key),event,hit[0] if hit else None,feed.get(e['token']))
        r.update(cid=e['meta'],first=key not in first,first10=bool(hit and hit[4]<10))
        first.setdefault(key,r)
        out.append(r)
    for label,items in [('all',out),('distinct',list(first.values()))]:
        print(label,len(items),{k:sum(v[k] for v in items) for k in ['eligible','first10','matched','before_hint','confirmed','ready_before_hint','ready_before_user','original_fast']})
        print('early top10',sum(x['first10'] and x['before_hint'] for x in items))
    for r in out:
        if r['matched']:print('hit',{k:v for k,v in r.items() if k not in ('cid','mint')})
    with open('docs/results/r131.csv','w') as f:
        w=csv.DictWriter(f,fieldnames=list(dict.fromkeys(k for r in out for k in r)))
        w.writeheader();w.writerows(out)
if __name__=='__main__':audit(Path(sys.argv[1]))
