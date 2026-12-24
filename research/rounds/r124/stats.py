from pathlib import Path
import sys,json,collections,statistics,math
def stats(path):
    a=list(map(json.loads,path.read_text().splitlines()))
    assert a[-1]['kind']=='end'
    secs=a[-1]['t']-a[0]['t']
    heads=[r for r in a if r['kind']=='head']
    ads={r['key']:r for r in a if r['kind']=='ad'}
    pages=[r for r in a if r['kind']=='page']
    hashes=[v for p in pages for v in p['mh']]
    print('elapsed',round(secs,2),'bytes',sum(r.get('n',0) for r in a),'counts',collections.Counter(r['kind'] for r in a))
    print('distinct heads',len({r['key'] for r in heads}),'depth',collections.Counter(r['depth'] for r in ads.values()),'removed',sum(r['remove'] for r in ads.values()))
    print('missing previous',sum(bool(x['prev'] and x['prev'] not in ads) for x in ads.values()),'entry types',collections.Counter(x[:4] for x in hashes))
    print('entries',len(hashes),'unique',len(set(hashes)),'per_sec',round(len(set(hashes))/secs,2),'head_only',len(set(v for p in pages if ads[p['ad']]['depth']==0 for v in p['mh'])))
    for name,seq in [('page_count',[len(p['mh']) for p in pages]),('read_ms',[1000*(p['t']-ads[p['ad']]['t']) for p in pages]),('poll_ms',[1000*(v['t']-u['t']) for u,v in zip(heads,heads[1:])])]:
        print(name,*(round(v,2) for v in [min(seq),statistics.median(seq),sorted(seq)[math.ceil(len(seq)*.95)-1],max(seq)]))
if __name__=='__main__':stats(Path(sys.argv[1]))
