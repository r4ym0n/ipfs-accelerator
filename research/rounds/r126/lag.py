from pathlib import Path
import csv,json,sys,statistics
def calc(rows,objects):
    dates={x['key']:x['Last-Modified'] for x in objects if x['status']==200 and 'Last-Modified' in x}
    for role in ['meta','image']:
        first={}
        for r in rows:
            if r['role']!=role or r['found']!='True' or r['ad'] not in dates:continue
            first.setdefault(r['cid'],r)
        g=list(first.values())
        print(role,len(g))
        for k,func in [('ad_minus_chain',lambda r:dates[r['ad']]-float(r['t0'])),('read_minus_ad',lambda r:float(r['at'])-dates[r['ad']]),('ad_minus_pump',lambda r:dates[r['ad']]-float(r['pump']))]:
            ts=[func(r) for r in g if k!='ad_minus_pump' or r['pump']]
            if ts:print(k,'min median max',*[round(n,3) for n in (min(ts),statistics.median(ts),max(ts))],'below -2 / above 2',sum(v< -2 for v in ts),sum(v>2 for v in ts))
    gap=[r['Date']-r['t'] for r in objects if 'Date' in r]
    if gap:print('server date minus client request',min(gap),max(gap))
if __name__=='__main__':
    with open(sys.argv[1]) as f:rows=list(csv.DictReader(f))
    calc(rows,list(map(json.loads,Path(sys.argv[2]).read_text().splitlines())))
