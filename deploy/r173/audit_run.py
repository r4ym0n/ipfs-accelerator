"""Compact R174 ledger for joins by block hash, log index and token."""
import sys,json,math,statistics,collections,hashlib
from report import report
def inspect(path):
    data=list(map(json.loads,open(path)))
    results={x['key']:x for x in data if x['kind']=='result'}
    removed={x['key'] for x in data if x['kind']=='removed'}
    rows=[]
    items={}
    for e in data:
        if e['kind']!='event' or e['key'] in removed:continue
        r=results.get(e['key'],{})
        i=r.get('image',{})
        k=hashlib.sha256((e['key']+e['token']).encode()).hexdigest()[:24]
        rows.append([k,e['site'],e['ts'],i.get('decoded'),r.get('available'),i.get('sha','')[:24],e['block']])
        if r.get('ref'):items.setdefault(r['ref'],[]).append(i.get('sha'))
    summary=report(path)
    summary['first']=rows[0][-1] if rows else None
    summary['last_block']=rows[-1][-1] if rows else None
    summary['different_bytes_same_ref']=sum(len(set(filter(None,g)))>1 for g in items.values())
    summary['stopped']=[x for x in data if x['kind'] in ('done','window_closed')]
    summary['gaps']=[]
    last=None
    for r in data:
        if r['kind']=='disconnect' and last is None:last=r['ts']
        if r['kind']=='connected' and last is not None:
            summary['gaps'].append([last,r['ts']])
            last=None
    summary['duration_gaps']=round(sum(y-x for x,y in summary['gaps']),2)
    for site in ('flap','four'):
        rr=[r for r in results.values() if r['site']==site and r['key'] not in removed]
        summary[site]['buckets']=collections.Counter(str(r.get('image',{}).get('verified')) for r in rr)
        summary[site]['candidate_before_200']=sum(r.get('image',{}).get('ready',math.inf)<200 for r in rr)
        summary[site]['unavailable_detail']=collections.Counter(str(r.get('image',{}).get('errors')) for r in rr if r.get('reason')=='unverified_or_missing')
    return dict(summary=summary,rows=rows)
if __name__=='__main__':
    x=inspect(sys.argv[1])
    if len(sys.argv)>2:
        for r in x['rows']:print(json.dumps(r,separators=(',',':')))
    else:print(json.dumps(x['summary'],separators=(',',':')))
