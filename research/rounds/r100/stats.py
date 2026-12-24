from rank import *
def pct(v):
    return [round(statistics.median(v),1),round(sorted(v)[(len(v)*95+99)//100-1],1)] if v else []
def scores(window):
    plan=json.loads((window.parent/'plan.json').read_text())
    rows=list(map(json.loads,(window/'events.jsonl').read_text().splitlines()))
    data={i:{x['cid']:x for x in rows if x['i']==i} for i in range(len(plan['targets']))}
    assert all(set(x)==set(plan['jobs']) for x in data.values())
    def ok(i,c):return data[i][c]['status']=='ok'
    def val(i,c):return data[i][c]['ms'] if ok(i,c) else float('inf')
    candidates=[]
    for i,group in data.items():
        records=list(map(json.loads,(window/str(i)/'peer.jsonl').read_text().splitlines()))
        assert all(x['peer']==plan['targets'][i].split('/')[-1] for x in records if 'peer' in x)
        hits=[c for c in group if ok(i,c)]
        med=pct([val(i,c) for c in hits])
        unique=sum(not ok(0,c) and not ok(1,c) for c in hits)
        faster=sum(val(i,c)<min(val(0,c),val(1,c)) for c in hits)
        print(i,plan['targets'][i].split('/')[-1][:13],len(hits),Counter(group[c]['role'] for c in hits),med,unique,faster,Counter(x['result'] for x in records if 'result' in x))
        if i>=2 and len(hits)>=4 and any(group[c]['role']=='image' for c in hits):
            candidates.append((unique,faster,len(hits),-med[0],i))
    print('selected',max(candidates)[-1] if candidates else None)
    return max(candidates)[-1] if candidates else None
if __name__=='__main__':scores(Path(sys.argv[1]))
