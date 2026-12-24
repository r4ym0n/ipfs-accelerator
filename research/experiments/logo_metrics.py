import sys,json,collections
from ws_metrics import dist

def analyze(p):
    a=list(map(json.loads,open(p)))
    assert a[-1]['kind']=='end'
    if any(r['kind']=='browser_end' for r in a):
        from page_metrics import analyze_pages
        return analyze_pages(p,a)
    if any(r['kind']=='browser' for r in a):
        from stream_metrics import analyze_stream
        return analyze_stream(a)
    def index(kind):
        result={}
        for r in a:
            if r['kind']==kind:result.setdefault(r['token'],r)
        return result
    c=index('chain');u=index('user')
    assert c.keys()==u.keys()
    ok={k for k,r in u.items() if r['ok']}
    print('events',len(c),'root',sum(bool(x['meta']) for x in c.values()),'image CID',sum('image' in r for r in u.values()),'loaded',len(ok),'errors',collections.Counter(r.get('source') for r in a if r['kind']=='error'))
    for name in ('PumpDev','PumpPortal'):
        w=[r for r in a if r['kind']=='ws' and r['source']==name]
        common={r['token'] for r in w}&c.keys()
        matches={r['token'] for r in w if r['token'] in common and c[r['token']]['meta'] in r['other']}
        leads=[(c[k]['t0']-min(r['t0'] for r in w if r['token']==k and c[k]['meta'] in r['other']))*1000 for k in matches]
        hits={r['token'] for r in w if r['token'] in ok and u[r['token']]['image'] in r['images']+r['other']}
        print(name,'frames',len(w),'unique',len(set(r['token'] for r in w)),'common',len(common),'verified overlap',len(common&ok),'img fields',sum(bool(r['fields']) for r in w),'any image matches',len(hits),'meta leads',dist(leads))
    page=index('page')
    if not page:return
    common=c.keys()&page.keys()
    hints={k for k in common if page[k]['image']}
    check={k for k in hints if 'image' in u[k]}
    correct={k for k in check if page[k]['image']==u[k]['image']}
    leads={k:u[k]['logo_start']-1000*(page[k]['ready']-c[k]['t0']) for k in correct}
    print('page attempts',len(page),'status',collections.Counter(x.get('status') for x in page.values()),'skips',len(index('skip')),'all hints',sum(bool(x['image']) for x in page.values()),'common',len(common),'common via',collections.Counter(page[k]['source'] for k in common))
    print('hints',len(hints),'verified',len(check),'correct',len(correct),'loaded',len(correct&ok),'no meta root',sum(not c[k]['meta'] for k in hints))
    print('before WS',sum(page[k]['ready']<c[k]['t0'] for k in correct),'before image GET',sum(x>0 for x in leads.values()),'delta',dist(leads.values()),'ready from trigger',dist(1000*(page[k]['ready']-page[k]['t0']) for k in correct),'bytes',dist(page[k]['wire'] for k in correct),'after full image',sum(page[k]['ready']>c[k]['t0']+u[k]['logo_end']/1000 for k in correct&ok))
    reused={k for k in correct if page[k].get('reused')}
    print('matched on reused connection',len(reused),'lead',dist(leads[k] for k in reused),
          'early',sum(leads[k]>0 for k in reused),'matched from WS',sum(page[k]['source']!='chain' for k in correct))
    print('unverified',len(hints-check),'warm submissions',sum(x.get('accepted',False) for x in a if x['kind']=='warm'))
if __name__=='__main__':
    for p in sys.argv[1:]:analyze(p)
