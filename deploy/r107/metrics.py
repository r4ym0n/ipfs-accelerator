import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r106'))
from compare import *
def analyze(paths):
    overall=Counter();winners=Counter();winner_ms=[];skews=[];groups=defaultdict(list);stage=defaultdict(list);mapping=Counter()
    for d in paths:
        ev=read(d/'events.jsonl')
        b,t=[{x['token']:x for x in ev if x.get('arm')==arm and x['kind']=='user'} for arm in ('base','third')]
        labels={r.get(k):k for r in t.values() for k in ('meta','image')}
        rows=read(d/'third/demand/peer.jsonl')
        ws=defaultdict(list)
        for x in rows:
            if x.get('peer','').startswith('Qmdv6') and x.get('in'):ws[x['in']].append(x['at'])
        hits=set()
        for x in rows:
            if 'http' in x:overall[(x['http'],x['code'])]+=1
            if 'winner' not in x:continue
            c=x['rootBlock'];role=labels.get(c,'child')
            p=x['winner'][:6]
            winners[p,role]+=1
            if p=='QmaSDH':
                hits.add(c)
                a=[v for v in rows if v.get('key')==c and v['http']=='verified']
                if len(a)==1:
                    winner_ms.append(a[0]['us']/1000)
                    if len(ws[c])==1:skews.append((ws[c][0]-x['at'])/1000)
        for k,r in t.items():
            if r.get('ok') and b[k].get('ok'):
                for s in ['metadata','logo']:
                    for name,u in [('base',b[k]),('third',r)]:
                        stage[s,name].append(u[s+'_end']-u[s+'_start'])
                groups[(r['meta'] in hits,r['image'] in hits)].append(r['logo_end']-b[k]['logo_end'])
                if r['logo_end']<=200<b[k]['logo_end']:mapping['gain']+=1
                if b[k]['logo_end']<=200<r['logo_end']:mapping['loss']+=1
    print(overall,winners,'winner ms',pct(winner_ms),'later wss',len(skews),sum(x>0 for x in skews),pct(skews),mapping)
    for k,v in groups.items():print(k,len(v),sum(i<0 for i in v),pct(v))
    print({k:pct(v) for k,v in stage.items()})
analyze(list(map(Path,sys.argv[1:])))
