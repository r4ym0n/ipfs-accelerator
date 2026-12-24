"""Count first verified logo availability. Missing outcomes stay in the denominator."""
import collections, json, math, sys

def summarize(events, results):
    tails=collections.Counter()
    times=[]
    for key in events:
        x=results.get(key,{})
        t=x.get('available')
        if t is None:
            tails[x.get('reason','missing')]+=1
            t=math.inf
        elif t>3000:
            if x['image']['decoded']<=3000:
                tails['post_decode']+=1
            elif x.get('path_ms',0)>3000:
                tails['late_path']+=1
            else:
                tails['after_path']+=1
        times.append(t)
    times.sort()
    return dict(n=len(times),unresolved={s:sum(t>s for t in times) for s in [500,1000,3000,10000]},
                failed=times.count(math.inf),tail3=tails,
                excess_seconds=round(sum(max(0,min(t,10000)-3000) for t in times)/1000,2),
                percentiles=[t if math.isfinite(t) else None for p in (.5,.95,.99)
                             for t in times[math.ceil(p*len(times))-1:math.ceil(p*len(times))]])

if __name__=='__main__':
    events={}
    results={}
    for row in map(json.loads,open(sys.argv[1])):
        k=row.get('key')
        if row['kind']=='event':events[k]=row['site']
        if row['kind']=='removed':events.pop(k,None)
        if row['kind']=='result':results[k]=row
    for site in sorted(set(events.values())):
        print(site,json.dumps(summarize([k for k,v in events.items() if v==site],results)))
