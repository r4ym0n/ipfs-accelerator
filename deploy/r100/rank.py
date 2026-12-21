from pathlib import Path
from collections import Counter,defaultdict
import json,ipaddress,sys,re,statistics
def load(d):
    kinds=json.loads((d/'roots.json').read_text())
    hits=defaultdict(dict);addrs=defaultdict(Counter);done={}
    for line in (d/'dht.txt').read_text().splitlines():
        if line.startswith('routing_table'):continue
        c,p,ms,addr=line.split(' ',3)
        if p=='done':done[c]=addr;continue
        hits[p][c]=int(ms)
        for ip in re.findall(r'(?:^| )/ip4/([0-9.]+)/tcp/4001(?= |$)',addr.strip('[]')):
            if ipaddress.ip_address(ip).is_global and not ipaddress.ip_address(ip).is_multicast:addrs[p][ip]+=1
    print(d.name,len(kinds),len(done),len(set().union(*hits.values())),len(hits),'deadlines',sum('deadline' in s for s in done.values()))
    return kinds,hits,addrs
if __name__=='__main__':
    a,b=[load(Path(d)) for d in sys.argv[1:]]
    print('overlap',len(set(a[0])&set(b[0])))
    for p in sorted(a[1],key=lambda p:(-len(a[1][p]),p))[:22]:
        print(p[:13],*[str(len(v[1].get(p,{})))+'/'+str(sum(v[0][k]=='image' for k in v[1].get(p,{}))) for v in [a,b]],a[2][p].most_common(1))
