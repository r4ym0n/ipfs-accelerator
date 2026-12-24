"""Summarize dual-source live trigger and retrieval measurements."""
import json,sys,collections,statistics

def q(xs):
    xs=sorted(xs)
    if not xs:return None
    def at(p):return xs[min(len(xs)-1,int((len(xs)-1)*p))]
    return {'n':len(xs),'p50':round(at(.5),2),'p90':round(at(.9),2),'max':round(xs[-1],2)}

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
    paths=collections.defaultdict(dict)
    starts={}
    for r in rows:
        if r.get('kind')=='measure_start':starts[r['mint']]=r
        if r.get('kind')=='path':paths[r['mint']][r['path']]=r
    valid=validated_images(rows)
    creates=[r for r in rows if r.get('kind')=='create']
    dup=[r for r in rows if r.get('kind')=='source_duplicate']
    out={'measured':len(starts),'creates':len(creates),'first_source':collections.Counter(r.get('source') for r in creates),
         'skips':collections.Counter(r.get('reason') for r in rows if r.get('kind')=='measure_skip'),
         'duplicates':len(dup),'duplicate_pairs':collections.Counter(r['first_source']+'→'+r['duplicate_source'] for r in dup)}
    for path in ('engine_retry','kubo','pump_pinata'):
        rs=[p[path] for p in paths.values() if path in p]
        s={'attempted':len(rs)}
        vals=[r['image_cid_ms'] for r in rs if 'image_cid_ms' in r]
        s['image_cid_ms']=q(vals)
        s['image_cid_ms_success']=len(vals)
        vals=[r['image_ready_ms'] for r in rs if ready_image(r,valid)]
        s['image_ready_ms']=q(vals)
        s['image_ready_ms_success']=len(vals)
        s['image_ready_crossvalidated']=sum(ready_image(r,valid) and r.get('image_signature') is not True for r in rs)
        s['meta_error']=collections.Counter(r.get('meta_error') for r in rs if r.get('meta_error'))
        s['attempts']=collections.Counter(r.get('attempts') for r in rs if r.get('attempts'))
        out[path]=s
    leads=[r['lag_ms'] for r in dup if r['first_source']=='pumpdev' and r['duplicate_source']=='pumpportal']
    out['pumpportal_lag_ms']=q(leads)
    rel={'engine_meta':[],'engine_ready':[],'kubo_meta':[],'kubo_ready':[]}
    examples=[]
    for r in dup:
        if r['first_source']!='pumpdev' or r['duplicate_source']!='pumpportal':continue
        p=paths.get(r['mint'],{})
        row={'mint':r['mint'],'lag_ms':r['lag_ms']}
        for prefix,path in (('engine','engine_retry'),('kubo','kubo')):
            x=p.get(path,{})
            if 'image_cid_ms' in x:rel[prefix+'_meta'].append(x['image_cid_ms']-r['lag_ms'])
            if ready_image(x,valid):rel[prefix+'_ready'].append(x['image_ready_ms']-r['lag_ms'])
            row[prefix+'_cid_minus_lag']=round(x.get('image_cid_ms',0)-r['lag_ms'],2) if 'image_cid_ms' in x else None
            row[prefix+'_ready_minus_lag']=round(x.get('image_ready_ms',0)-r['lag_ms'],2) if ready_image(x,valid) else None
        examples.append(row)
    for k,v in rel.items():
        out[k+'_minus_pumpportal_lag']=q(v)
        out[k+'_before_pumpportal']=sum(x<0 for x in v)
    out['duplicate_examples']=examples
    pump=[m for m in starts if m.endswith('pump')]
    out['pump_suffix']=len(pump)
    for label,ms in (('pump_suffix',set(pump)),('other',set(starts)-set(pump))):
        rs=[paths[m]['engine_retry'] for m in ms if 'engine_retry' in paths[m] and 'image_cid_ms' in paths[m]['engine_retry']]
        out[label+'_engine_image_cid_ms']=q([r['image_cid_ms'] for r in rs])
        out[label+'_engine_peers']=collections.Counter(r.get('meta_peer') for r in rs)
    print(json.dumps(out,indent=2,sort_keys=True,default=lambda x:dict(x) if isinstance(x,collections.Counter) else x))
if __name__=='__main__':main(sys.argv[1])
