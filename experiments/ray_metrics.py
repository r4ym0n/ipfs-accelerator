import collections,json,sys
from ws_metrics import dist
def analyze(p):
    a=list(map(json.loads,open(p)))
    assert a[-1]['kind']=='end'
    q={x['cid']:x for x in a if x['kind']=='dispatch'}
    assert len(q)==a[-1]['requests']
    print('requests',len(q),'hinted',sum(x['hinted'] for x in q.values()),'signals',a[-1]['hints'],'events',collections.Counter(x['kind'] for x in a))
    print('warm success',sum(x['kind']=='warm' and x['ok'] for x in a))
    arms={}
    for k in ('demand','merged'):
        r={x['cid']:x for x in a if x['kind']=='read' and x['arm']==k}
        assert r.keys()==q.keys()
        arms[k]=r
        print(k,'states',collections.Counter(x.get('state') for x in r.values()),'success',dist(x['ms'] for x in r.values() if x['ok']),'deadlines',[sum(x['ok'] and x['ms']<=v for x in r.values()) for v in (500,1000,3000,10000)])
    pairs=[(arms['demand'][c],arms['merged'][c]) for c in q]
    both=[(x,y) for x,y in pairs if x['ok'] and y['ok']]
    print('both',len(both),'conflicts',sum(x['sha']!=y['sha'] for x,y in both),'wins for both ok',sum(x['ms']>y['ms'] for x,y in both),'delta',dist(x['ms']-y['ms'] for x,y in both))
    print('only merged',sum(y['ok'] and not x['ok'] for x,y in pairs),'only demand',sum(x['ok'] and not y['ok'] for x,y in pairs),'dispatch skew',dist(abs(x['start']-y['start'])*1000 for x,y in pairs))
if __name__=='__main__':analyze(sys.argv[1])
