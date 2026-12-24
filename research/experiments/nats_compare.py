"""Public detail view versus overlapping independent Kubo reads."""
from pathlib import Path
import json,sys
def rows(p):return list(map(json.loads,(p/'events.jsonl').open()))
def compare(d,history):
    b=rows(d)
    a=rows(Path(next(x['folder'] for x in b if x['kind']=='browser')))
    nav=next(x for x in a if x['kind']=='navigation')
    page=nav['page'].split('/')[1]
    ref=next(x for x in rows(history) if x.get('token')==page and x['kind']=='user' and x['ok'])
    stop=next(x for x in a if x['kind']=='counts')
    print(nav['status'],stop['counts'])
    streams=[x for x in a if x['kind']=='stream']
    roots={v for x in streams for v in x['roots']}
    print('detail same frame',sum(x['page_mint'] and {ref['meta'],ref['image']}<=set(x['roots']) for x in streams),'roots',len(roots))
    hi=min(stop['at'],next(x['end'] for x in b if x['kind']=='subscription' and 'end'in x))
    for host in ['stream-web.pump.fun','prod-v2.nats.realtime.pump.fun']:
        t=next((x['at'] for x in a if x.get('host')==host),None)
        if t is None:continue
        lo=max(t,next(x['start'] for x in b if x['kind']=='subscription' and 'start'in x))
        e={x['token']:x for x in b if x['kind']=='chain' and lo<=x['t0']<=hi}
        ok=[x for x in b if x['kind']=='user' and x['token'] in e and x['ok']]
        print(host,round(hi-lo,2),'chain',len(e),'meta',sum(bool(x['meta']) for x in e.values()),'loaded',len(ok))
        if host.startswith('stream-'):print('matched meta,image',*[sum(x[k] in roots for x in ok) for k in ['meta','image']])
if __name__=='__main__':compare(*map(Path,sys.argv[1:]))
