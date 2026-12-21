import json,glob,base64,datetime,collections,sys
def mh(c):
    if c.startswith('Qm'):
        v=0
        for ch in c:v=v*58+'123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'.index(ch)
        return v.to_bytes(34,'big').hex()
    return base64.b32decode(c[1:].upper()+'======')[2:].hex()
ids=open('runs/r177/ids').read().splitlines()
d={mh(c):i for i,c in enumerate(ids,1)}
d.update({c:i for i,c in enumerate(ids,1)})
times=[datetime.datetime.strptime("20261221"+t+"+0800","%Y%m%d%H%M%S%z").timestamp() for t in sys.argv[1].split(',')]
seen={}
windows=[]
for folder in sorted(glob.glob('/opt/lab137/cycle-*')):
    stamps=[]
    for fn in ('ads','events'):
        for line in open(folder+'/'+fn+'.jsonl'):
            try:r=json.loads(line)
            except ValueError:continue
            k=r['kind']
            if k not in ('page','probe','chain','user'):continue
            t=r.get('t',r.get('t0'))
            if k=='page':stamps.append(t)
            for x in (r.get('mh',[]) if k=='page' else [r.get('mh'),r.get('image'),r.get('meta')]):
                if isinstance(x,str) and x in d:
                    i=d[x]
                    seen[k,i]=min(seen.get((k,i),t),t)
    if stamps:windows.append((min(stamps),max(stamps)))
print(len(windows),min(windows),max(windows),sum(any(a<=t<=b for a,b in windows) for t in times))
for (k,i),t in sorted(seen.items()):print(k,i,round(t-times[i-1],1))
print(collections.Counter(k for k,i in seen))
