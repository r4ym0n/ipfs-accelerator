import json,math,statistics,sys,collections
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
C=collections.Counter
def folder(n):
    return Path((ROOT/f'runs/logs/r{n}.log').read_text().splitlines()[0])
def read(d,fn='events.jsonl'):
    rows=[]
    with (d/fn).open() as stream:
        for l in stream:
            if l.endswith('\n'):rows.append(json.loads(l))
    return rows
def q(xs):
    xs=sorted(xs)
    return [len(xs),round(statistics.median(xs),2),round(xs[math.ceil(.95*len(xs))-1],2)] if xs else [0]
def deadlines(xs):return [sum(t<=n for t in xs) for n in (500,1000,3000,10000)]
def trace(n):
    d=folder(n)
    r=read(d)
    u=[x for x in r if x['kind']=='user']
    t=read(d,'demand/trace51.jsonl')
    print('users',len(u),'last',r[-1]['kind'],'trace',C(x['stage'] for x in t))
    hits=[x for x in u if x['ok']]
    print('deadlines',deadlines([x['logo_end'] for x in hits]),q(x['logo_end'] for x in hits))
    print('failed',C((x['step'],x['error']) for x in u if not x['ok']))
    for role,field in [('metadata','meta'),('logo','image')]:
        print(role,'states',C(x.get(role+'_flight') for x in u))
        for a,b in [('start','headers'),('start','first'),('first','end'),('start','end')]:
            print(role,a,b,q(x[role+'_'+b]-x[role+'_'+a] for x in hits))
        ids={x[field] for x in u if x.get(field)}
        roots=[x for x in t if x['cid'] in ids]
        print(role,'first verified',q(x['us']/1000 for x in roots if x['stage']=='verified'),'wrote',q(x['us']/1000 for x in roots if x['stage']=='put'))
        print(role,'success finish',q(x['us']/1000 for x in roots if x['stage']=='finish' and x['a']),'fail',sum(x['stage']=='finish' and not x['a'] for x in roots))
        waits=[]
        for x in hits:
            av=[v for v in roots if v['cid']==x[field] and v['stage']=='put' and v['start']/1000>=x['t0']*1000+x[role+'_start']]
            if av:waits.append(x['t0']*1000+x[role+'_end']-(av[0]['start']+av[0]['us'])/1000)
        print('user finish minus root put',q(waits),'before',sum(v<0 for v in waits))
    print('parse',q(x['logo_start']-x['metadata_end'] for x in hits))
    print('format',C(x.get('format') for x in hits),'size',q(x['logo_bytes'] for x in hits))
    for k in sorted(set(x['peer'][:6] for x in t if x['peer'])):
        a=[x for x in t if x['stage']=='ask' and x['peer'].startswith(k)]
        print(k,len(a),'connected',q(x['a']/1000 for x in a if x['a']),'stream open',q((x['b']-x['a'])/1000 for x in a if x['b']),'reply',q((x['d']-x['b'])/1000 for x in a if x['d']))
def history(n):
    d=folder(n)
    r=read(d);t=read(d,'demand/trace51.jsonl')
    seq=sorted([x for x in t if x['stage']=='finish' and x['a'] and x['peer']],key=lambda x:x['start'])
    events={x['cid']:x for x in seq}
    print(n,'verified roots',len(seq),C(x['peer'][:6] for x in seq))
    for x in seq:x['end']=x['start']+x['us']
    if len(seq)<8:return
    test=seq[len(seq)//2:]
    train=[x for x in seq[:len(seq)//2] if x['end']<test[0]['start']]
    if not train:return
    static=C(x['peer'] for x in train).most_common(1)[0][0]
    print('train/test',len(train),len(test),'static',static[:6],sum(x['peer']==static for x in test))
    for window in (1,5,20,60):
        same=0
        for x in test:
            past=sorted([v for v in seq if v['end']<x['start']],key=lambda v:v['end'])[-window:]
            pred=C(v['peer'] for v in past).most_common(1)[0][0]
            same+=pred==x['peer']
        print('history',window,same)
    pairs=[(events[x['meta']],events[x['image']]) for x in r if x['kind']=='user' and x.get('image') in events and x.get('meta') in events and events[x['meta']]['end']<events[x['image']]['start']]
    print('sequential pairs',len(pairs),'same',sum(a['peer']==b['peer'] for a,b in pairs))
if __name__=='__main__':
    trace(51);history(51)
