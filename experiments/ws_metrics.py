"""Post-hoc join. The denominator always comes from the user subscription."""
import json,sys,math,statistics,collections

def dist(xs):
    xs=sorted(xs)
    if xs:return len(xs),round(statistics.median(xs),1),round(xs[math.ceil(len(xs)*.95)-1],1)

def analyse(paths,partial=False):
    cases=[]
    for name in paths:
        with open(name) as stream:rows=list(map(json.loads,stream))
        if not partial:assert any(x['kind']=='end' for x in rows)
        e={x['token']:x for x in rows if x['kind']=='request'}
        signals=collections.defaultdict(list)
        reads=collections.defaultdict(dict)
        warm=collections.defaultdict(list)
        for x in rows:
            if x['kind']=='signal':signals[x['token']].append(x)
            if x['kind']=='user':reads[x['token']][x['arm']]=x
            if x['kind']=='warm':warm[x['token']].append(x)
        print(name,'requests',len(e),'no root',sum(not r['meta'] for r in e.values()),
              'feeds',collections.Counter(x.get('source') for x in rows if x['kind']=='feed_error'))
        if not partial:
            assert len([x for x in rows if x['kind']=='user'])==3*len(e)
            assert sum(x['kind']=='request' for x in rows)==len(e)
            assert next(x['n'] for x in rows if x['kind']=='end')==len(e)
            assert any(x['kind']=='chain' and 'end' in x for x in rows)
        origin=next((r['start'] for r in rows if r['kind']=='chain' and 'start' in r),None)
        if origin:
            print('http status',collections.Counter((x['idx'],x['status']) for x in rows if x['kind']=='upstream'),
                  '429 before WS',sum(x['kind']=='upstream' and x['status']==429 and x['at']<origin for x in rows),
                  'skips',sum(x['kind']=='cooldown' for x in rows))
        for mint,r in e.items():
            if len(reads[mint])!=3 and partial:continue
            assert set(reads[mint])=={'cold','base','merged'}
            cases.append((r,signals[mint],reads[mint],warm[mint]))
    print('paired',len(cases))
    for r,s,rr,w in cases:
        assert all(x['meta']==r['meta'] and x['t0']==r['t0'] for x in rr.values())
        for x in rr.values():
            if x['ok']:
                assert 0<=x['metadata_start']<=x['metadata_end']<=x['logo_start']<=x['logo_end']<=10000
    print('same metadata, all available images',*[sum(len({x[key] for x in rr.values() if key in x})>1
          for _,_,rr,_ in cases) for key in ['metadata_sha','image','logo_sha']],'conflicts')
    deltas=[]
    for source in ('PumpDev','PumpPortal','Chord','any'):
        hits=[]
        for r,s,_,_ in cases:
            arrivals=[x['t0'] for x in s if x['meta'] and x['meta']==r['meta'] and source in ('any',x['source'])]
            if arrivals:hits.append(1000*(r['t0']-min(arrivals)))
        print('matching meta',source,'ahead',sum(x>0 for x in hits),'lead ms',dist(hits))
        if source=='any':deltas=hits
    print('lead buckets <0 / 0-500 / 500-1000 / >=1000',sum(x<0 for x in deltas),sum(0<=x<500 for x in deltas),
          sum(500<=x<1000 for x in deltas),sum(1000<=x for x in deltas))
    print('no source event',sum(not s for r,s,_,_ in cases),'missing matching meta',len(cases)-len(deltas))
    print('first GET skew', dist(max(ts)-min(ts) for _,_,rr,_ in cases if len(ts:=[x['metadata_start'] for x in rr.values() if 'metadata_start' in x])==3))
    def valid(x):return x['ok'] and x['logo_end']<=10000
    print('unique roots',len({r['meta'] for r,_,_,_ in cases if r['meta']}),
          len({v['image'] for _,_,rr,_ in cases for v in rr.values() if v.get('image')}))
    for group in ('early','late','unknown'):
        subset=[]
        for r,s,rr,w in cases:
            starts=[x['t0'] for x in s if x['meta'] and x['meta']==r['meta']]
            state='unknown' if not starts else 'early' if min(starts)<r['t0'] else 'late'
            if state==group:subset.append(rr['merged'])
        print(group,len(subset),'merged ok',sum(valid(x) for x in subset),'<=1s',
              sum(valid(x) and x['logo_end']<=1000 for x in subset))
    for arm in ('cold','base','merged'):
        users=[rr[arm] for _,_,rr,_ in cases]
        ok=[x for x in users if x['ok'] and x['logo_end']<=10000]
        print(arm,'WS->image',dist(x['logo_end'] for x in ok),'deadlines',[sum(x['logo_end']<=t for x in ok) for t in (500,1000,3000,10000)])
        print('WS->meta',dist(x['metadata_end'] for x in users if 'metadata_end' in x and x['metadata_end']<=10000),
              'logoGET',dist(x['logo_end']-x['logo_start'] for x in ok))
        print('hot',*[collections.Counter(x.get(role+'_hot') for x in users) for role in ('metadata','logo')])
        print('dispatch',dist(x['metadata_start'] for x in users if 'metadata_start' in x))
        print('ok meta, logo time, stages >500ms',dist(x['metadata_end'] for x in ok),
              dist(x['logo_end']-x['logo_start'] for x in ok),
              sum(x['metadata_end']>500 for x in ok),sum(x['logo_end']-x['logo_start']>500 for x in ok))
        print('ok both roots initially cold',sum(x.get('metadata_hot')==x.get('logo_hot')=='false' for x in ok))
        print('failures',collections.Counter((x.get('step'),x.get('error')) for x in users if x not in ok))
        print('uncached unique image stage',len({x['image'] for x in ok if x.get('logo_hot')=='false'}))
        if arm!='cold':
            leads=[]
            for r,s,rr,w in cases:
                u=rr[arm]
                finishes=[x['at'] for x in w if x['arm']==arm and x.get('status')=='ok' and x.get('image')==u.get('image') and x.get('meta')==u['meta']]
                if finishes and valid(u):leads.append(1000*(min(finishes)-u['t0'])-u['logo_end'])
            print('GET before recorded warm success',sum(x>0 for x in leads),'delta',dist(leads))
            print('warm recorded before WS',sum(any(x['arm']==arm and x['status']=='ok' and x['at']<r['t0'] for x in w) for r,s,rr,w in cases))
    for arm in ('cold','base'):
        pairs=[(rr[arm],rr['merged']) for r,s,rr,w in cases]
        print('merged wins with both merged roots initially cold',sum(valid(b) and b.get('metadata_hot')==b.get('logo_hot')=='false' and not valid(a) for a,b in pairs))
        both=[(a,b) for a,b in pairs if valid(a) and valid(b)]
        print(arm,'vs merged','both',len(both),'match',sum(all(a[k]==b[k] for k in ('metadata_sha','image','logo_sha')) for a,b in both),
              'merged faster',sum(a['logo_end']>b['logo_end'] for a,b in both),
              'only control',sum(valid(a) and not valid(b) for a,b in pairs),'only merged',sum(valid(b) and not valid(a) for a,b in pairs))
if __name__=='__main__':analyse([p for p in sys.argv[1:] if p!='--partial'],'--partial' in sys.argv)
