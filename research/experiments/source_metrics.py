import sys,json,collections,statistics
for p in sys.argv[1:]:
    rows=list(map(json.loads,open(p)))
    assert any(r.get('end') for r in rows)
    events={}
    for r in rows:
        if r['kind']=='chain' and r.get('token'):events.setdefault(r['token'],r)
    print('events',len(events),collections.Counter(r['uri_kind'] for r in events.values()))
    print('nonroots',collections.Counter(r['mh'] for r in events.values() if not r['meta']))
    for source in ('PumpDev','PumpPortal','Chord'):
        signals={}
        for x in rows:
            if x['kind']=='signal' and x['source']==source:
                signals.setdefault(x['token'],x)
        common=events.keys()&signals.keys()
        same=[k for k in common if events[k]['meta'] and events[k]['meta']==signals[k]['meta']]
        leads=[1000*(events[k]['t0']-signals[k]['t0']) for k in same]
        print(source,'unique',len(signals),'image roots',sum(bool(x['image']) for x in signals.values()),'common',len(common),
              'common with image',sum(bool(signals[k]['image']) for k in common),
              'matched meta',len(same),'ahead',sum(d>0 for d in leads),'median',round(statistics.median(leads),1) if leads else None)
