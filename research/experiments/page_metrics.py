import collections,sys,json
from pathlib import Path
from ws_metrics import dist

def analyze_pages(path,rows):
    assert next(x['code'] for x in rows if x['kind']=='browser_end')==0
    for p in sorted(Path(path).parent.glob('*.jsonl')):
        if p.name=='events.jsonl':continue
        a=list(map(json.loads,p.open()))
        site=p.stem
        n=next((x for x in a if x['kind']=='navigation'),{})
        print(site,'status',n.get('status'), 'end',a[-1].get('counts'), 'failure',[x['error'] for x in a if x['kind']=='failure'])
        if n.get('status')!=200 or a[-1]['kind']!='end':continue
        ev={x['token']:x for x in rows if x['kind']=='chain' and x.get('platform',site)==site and n['at']<=x['t0']<=a[-1]['at']}
        user={x['token']:x for x in rows if x['kind']=='user' and x['token'] in ev}
        frames=[x for x in a if x['kind']=='frame']
        mints={k for x in frames for k in x['mints']}
        cid={c for x in frames for c in x['roots']}
        imgs={c for x in a if x['kind']=='image_request' for c in x['roots']}
        match={k for k,x in user.items() if x.get('image') in cid}
        bound={k:min(x['t'] for x in frames if k in x['mints'] and user[k]['image'] in x['roots']) for k in match if any(k in x['mints'] and user[k]['image'] in x['roots'] for x in frames)}
        print('window',round(a[-1]['at']-n['at'],1),'events',len(ev),'roots',sum(bool(x.get('meta')) for x in ev.values()),'visible tokens',len(ev.keys()&mints),'CID candidates',len(cid),'image requests roots',len(imgs))
        print('known images',sum('image' in x for x in user.values()),'loaded',sum(x['ok'] for x in user.values()),'meta in WS',sum(x['meta'] in cid for x in user.values()),'image in WS',len(match),'image in requests',sum(x.get('image') in imgs for x in user.values()),'same frame lead',dist(user[k]['logo_start']-1000*(t-ev[k]['t0']) for k,t in bound.items()))
        if site=='four':
            lookups=[x for x in rows if x['kind']=='four_read' and x['token'] in ev]
            http={x['digest'] for x in lookups if x.get('digest')}
            observed={d for x in a if x['kind']=='cdn' for d in x['images']}
            req={x['digest'] for x in a if x['kind']=='cdn_req'}
            print('four',collections.Counter(x.get('status') for x in lookups),'bound digest count',len(http),'ws',len(observed),'matched',len(http&observed),'requests',len(req),'matched',len(http&req))
if __name__=='__main__':
    for name in sys.argv[1:]:analyze_pages(name,list(map(json.loads,open(name))))
