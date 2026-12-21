from stats import *
def analyze(ds):
    connect=[];send=[];post=[];put=[];cold=[];pred=[]
    for d in ds:
        for path in sorted(d.glob('*/demand/peer.jsonl')):
            rows=read(path)
            asks=[x for x in rows if 'peer' in x]
            wins=[x for x in asks if x['result']=='block']
            first={}
            for x in sorted(asks,key=lambda y:y['at']):first.setdefault(x['peer'],x)
            for x in asks:
                if x is first[x['peer']]:
                    if x['sent']:cold.append(x['connect']/1000)
                elif x['sent']:
                    connect.append(x['connect']/1000)
                    send.append((x['sent']-x['connect'])/1000)
            post.extend((x['us']-x['sent'])/1000 for x in wins)
            put.extend(x['us']/1000 for x in rows if 'put' in x)
            print(d.name,path.parents[1].name,[(p[:5],len([x for x in asks if x['peer']==p]),len(v),pct([(x['us']-x['sent'])/1000 for x in v]),Counter(x['result'] for x in asks if x['peer']==p and x['result'] not in ('context canceled','block'))) for p in first for v in [[x for x in wins if x['peer']==p]]])
            seen=set()
            for x in sorted(asks,key=lambda y:y['at']):
                if x['cid'] in seen:continue
                seen.add(x['cid'])
                prev=sorted([y for y in wins if y['at']+y['us']<x['at']],key=lambda y:y['at']+y['us'])
                now=[y for y in wins if y['cid']==x['cid']]
                if len(prev)<5 or len(now)!=1:continue
                pred.append((now[0]['peer'][:5],prev[-1]['peer'][:5],Counter(y['peer'][:5] for y in prev[-5:]).most_common(1)[0][0]))
    print('timing n,ms',[(len(v),pct(v)) for v in [cold,connect,send,post,put]])
    print('next',len(pred),Counter(x[0] for x in pred),sum(a==b for a,b,c in pred),sum(a==c for a,b,c in pred))
if __name__=='__main__':analyze(list(map(Path,sys.argv[1:])))
