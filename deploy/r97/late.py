from stats import *
def detail(d):
    rows=read(d/'third/demand/peer.jsonl')
    fb=[x for x in rows if x.get('peer','').startswith('12D3KooWGt')]
    ask=defaultdict(list)
    for r in fb:
        if r.get('sent'):ask[r['cid'],r['conn']].append(r)
    lag=[];hits=set();unmatched=0;other=Counter();elapsed=[]
    for x in fb:
        if 'in' not in x:continue
        c=x['in']
        a=ask[c,x['conn']]
        if len(a)!=1:unmatched+=1;continue
        r=a[0]
        hits.add(c)
        lag.append((x['at']-r['at']-r['us'])/1000)
        elapsed.append((x['at']-r['at'])/1000)
        other.update(y['peer'][:10] for y in rows if y.get('cid')==c and y.get('result')=='block')
    print(d,len(hits),unmatched,'after',sum(x>0 for x in lag),pct(lag),'elapsed',pct(elapsed),'others',other)
    indexed={x['cid']:x for x in read(Path('runs/r98/index.jsonl'))}
    print('index overlap',len(hits & set(indexed)))
if __name__=='__main__':
    for d in sys.argv[1:]:detail(Path(d))
