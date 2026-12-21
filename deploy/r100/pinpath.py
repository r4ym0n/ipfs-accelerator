from stats import *
def measure(d):
    allrows=[]
    for a in ['base','pool']:
        rows=list(map(json.loads,(d/a/'demand/peer.jsonl').read_text().splitlines()))
        probe={r['cid'] for r in rows if r.get('probe')}
        blocks=defaultdict(list)
        for r in rows:
            if not r.get('peer','').startswith('Qmdv6') or not r.get('sent') or r['cid'] in probe:continue
            m=[x for x in rows if x.get('in')==r['cid'] and x['slot']==r['slot'] and x['conn']==r['conn'] and x['peer']==r['peer'] and x['at']>=r['at']]
            if len(m)==1:blocks[r['cid']].append((r['ip'],(m[0]['at']-r['at'])/1000))
        allrows.append({c:v[0] for c,v in blocks.items() if len(v)==1})
    b,p=allrows
    for same in [True,False]:
        cs=[c for c in b.keys()&p.keys() if (b[c][0]==p[c][0])==same]
        delta=[p[c][1]-b[c][1] for c in cs]
        print(d.name,same,len(cs),sum(x<0 for x in delta),pct(delta),pct([b[c][1] for c in cs]),pct([p[c][1] for c in cs]))
for d in sys.argv[1:]:measure(Path(d))
