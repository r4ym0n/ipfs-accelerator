"""Compare passive GMGN observations against the independent reader by mint."""
import json,sys,math
from pathlib import Path
def compare(browser,chain):
    info=json.loads((browser/'summary.json').read_text())
    events=list(map(json.loads,(chain/'events.jsonl').open()))
    sub=[x for x in events if x['kind']=='subscription']
    lo=max(info['nav'],next(x['start'] for x in sub if 'start' in x))
    hi=min(info['end'],next(x['end'] for x in sub if 'end' in x))
    assert hi>lo
    tokens={x['token']:x['t0'] for x in events if x['kind']=='chain' and lo<=x['t0']<=hi}
    readers={x['token']:x for x in events if x['kind']=='user' and x['token'] in tokens and x.get('ok')}
    rows=list(map(json.loads,(browser/'public.jsonl').open()))
    pictures={}
    for r in rows:
        if 'picture' in r:pictures.setdefault(r['picture'],r['at'])
    print('overlap_s',round(hi-lo,2),'chain',len(tokens),'pump_suffix',sum(t.endswith('pump') for t in tokens),'loaded',len(readers))
    totals=sorted(r['total'] for r in readers.values())
    print('independent cumulative',*[sum(x<=n for x in totals) for n in (500,1000,3000,10000)],'p50 p95 ms',*[totals[math.ceil(len(totals)*q)-1] for q in (.5,.95) if totals])
    for topic in sorted(set(r['topic'] for r in rows if 'topic' in r)):
        ms={};pairs={};roots=set()
        for r in rows:
            if r.get('topic')!=topic or not lo<=r['at']<=hi:continue
            for m in r['mints']:ms.setdefault(m,r['at'])
            for m,h in r.get('pairs',[]):pairs.setdefault((m,h),r['at'])
            roots.update(r['roots'])
        delays=[round((pictures[h]-v)*1000,1) for (m,h),v in pairs.items() if h in pictures]
        print(topic,'mints',len(ms),'CID',len(roots),'pairs',len(pairs),'matched_picture',len(delays),'before_picture',sum(d>0 for d in delays),'chain_matches',len(tokens.keys() & ms.keys()),'paired_chain',len({m for m,h in pairs}&tokens.keys()))
        print('arrival_minus_chain_ms',sorted(round((ms[m]-tokens[m])*1000) for m in ms.keys()&tokens.keys())[:20])
if __name__=='__main__':compare(*map(Path,sys.argv[1:]))
