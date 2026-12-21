"""Separate time saved on metadata from downstream image fetch variation."""
from research_metrics import *
def diagnose():
    a=read(folder(60))
    start=next(x['t'] for x in a if x['kind']=='start')
    stop=next((x['at'] for x in a if x['kind']=='stop'),a[-1]['at'])
    expected={x['token'] for x in read(folder(52)) if x['kind']=='chain' and start<=x['t0']<=stop}
    pairs=[x for x in a if x['kind']=='pair']
    print('duration',round(stop-start,2),'coverage',len(expected),'diff',len(expected^{x['token'] for x in pairs}))
    users={(x['token'],x['arm']):x for x in a if x['kind']=='user'}
    signals={}
    for x in a:
        if x['kind']=='ws' and x.get('meta'):signals.setdefault((x['token'],x['meta']),x['t0'])
    dt=[];seen=set();wins=[];stages=collections.defaultdict(list)
    for x in pairs:
        t=x['token'];c=x['meta'];arm=x['warm']
        if not c:continue
        if (t,c) in signals:dt.append(1000*(signals[t,c]-x['t0']))
        if (t,arm) not in users:continue
        w=users[t,arm];b=users.get((t,'base' if arm=='merged' else 'merged'))
        if not b:continue
        if c not in seen:wins.append((b,w))
        seen.add(c)
        if b['ok'] and w['ok']:
            for k in ['all',w.get('metadata_flight')]:
                stages[k].append((w['metadata_end']-b['metadata_end'],(w['logo_end']-w['logo_start'])-(b['logo_end']-b['logo_start']),w['logo_end']-b['logo_end']))
    print('early',sum(v<0 for v in dt),q(dt))
    for k,p in stages.items():print(k,[q(col) for col in zip(*p)])
    for cutoff in (500,1000,3000,10000):
        print(cutoff,C(tuple(int(r['ok'] and r['logo_end']<=cutoff) for r in pair) for pair in wins))
    print('join age',q(r['metadata_age'] for r in users.values() if r.get('metadata_flight')=='join_warm'))
    print('http',C((x['reuse'],x['reason']) for x in a if x['kind']=='gateway'))
    print('formats',C(x.get('format') for x in read(folder(51)) if x.get('ok')))
if __name__=='__main__':diagnose()

def new_image():
    from pair_metrics import compare
    a=read(folder(60))
    users={(x['token'],x['arm']):x for x in a if x['kind']=='user'}
    imgs=set();roots=set();first=[];missing=0
    for x in a:
        if x['kind']!='pair' or not x['meta']:continue
        t=x['token'];arm=x['warm']
        b=users[t,'base' if arm=='merged' else 'merged'];w=users[t,arm]
        image=b.get('image') or w.get('image')
        if not image:missing+=1;continue
        if image not in imgs and x['meta'] not in roots:first.append((b,w))
        imgs.add(image);roots.add(x['meta'])
    print('first meta and image',len(first),'no image ID',missing)
    compare(first)
if __name__=='__main__':new_image()
