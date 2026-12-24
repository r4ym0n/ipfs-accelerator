"""Summarize live_race path timings."""
import json,sys,collections,statistics

def q(xs):
    xs=sorted(xs)
    if not xs:return None
    def pct(p):return xs[min(len(xs)-1,int((len(xs)-1)*p))]
    return {'n':len(xs),'p50':round(pct(.5),2),'p90':round(pct(.9),2),'max':round(xs[-1],2)}

def ready_image(r,validated=()):
    if 'image_ready_ms' not in r or r.get('image_complete') is False:
        return False
    if r.get('image_signature') is True:
        return True
    return 'image_signature' not in r and r.get('image_cid') in validated

def validated_images(rows):
    return {r.get('image_cid') for r in rows
            if r.get('image_cid') and r.get('image_complete',True) and r.get('image_signature') is True}

def main(path):
    rows=[json.loads(x) for x in open(path) if x.strip()]
    creates=[r for r in rows if r.get('kind')=='create']
    skips=[r for r in rows if r.get('kind')=='measure_skip']
    paths=collections.defaultdict(list)
    for r in rows:
        if r.get('kind')=='path':paths[r['mint']].append(r)
    valid=validated_images(rows)
    names=sorted({r['path'] for rs in paths.values() for r in rs})
    summary={}
    for name in names:
        rs=[r for rs in paths.values() for r in rs if r['path']==name]
        summary[name]={
          'attempted':len(rs),
          'meta_success':sum('meta_ms' in r for r in rs),
          'image_cid_success':sum('image_cid_ms' in r for r in rs),
          'image_ready_success':sum(ready_image(r,valid) for r in rs),
          'image_ready_crossvalidated':sum(ready_image(r,valid) and r.get('image_signature') is not True for r in rs),
          'meta_ms':q([r['meta_ms'] for r in rs if 'meta_ms' in r]),
          'image_cid_ms':q([r['image_cid_ms'] for r in rs if 'image_cid_ms' in r]),
          'image_ready_ms':q([r['image_ready_ms'] for r in rs if ready_image(r,valid)]),
          'meta_errors':collections.Counter(r.get('meta_error') or str(r.get('meta_status','ok')) for r in rs if 'meta_ms' not in r),
          'image_errors':collections.Counter((r.get('image_error') or str(r.get('image_status','ok'))) for r in rs if 'image_cid' in r and not ready_image(r,valid)),
        }
    winners=collections.Counter()
    image_winners=collections.Counter()
    pair_rows=[]
    for mint,rs in paths.items():
        cand=[r for r in rs if 'image_cid_ms' in r]
        if cand:
            best=min(cand,key=lambda r:r['image_cid_ms'])
            winners[best['path']]+=1
        ready=[r for r in rs if ready_image(r,valid)]
        if ready:
            best=min(ready,key=lambda r:r['image_ready_ms'])
            image_winners[best['path']]+=1
            pair_rows.append((mint,best['path'],best['image_ready_ms']))
    out={'creates':len(creates),'skips':len(skips),'measured':len(paths),'summary':summary,
         'image_cid_winner':winners,'image_ready_winner':image_winners,
         'best_image_ready_ms':q([x[2] for x in pair_rows])}
    print(json.dumps(out,indent=2,sort_keys=True,default=dict))
if __name__=='__main__':main(sys.argv[1])
