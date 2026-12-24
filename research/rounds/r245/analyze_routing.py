"""Summarize fresh-CID DHT, indexer and IPNI-entry visibility timings."""
import collections,json,sys
sys.path.insert(0,'services/fetchd/src')
import fetchd

def q(xs):
    xs=sorted(xs)
    if not xs:return None
    def at(p):return xs[min(len(xs)-1,int((len(xs)-1)*p))]
    return {'n':len(xs),'p50':round(at(.5),2),'p90':round(at(.9),2),'max':round(xs[-1],2)}

def mhhex(cid):
    parsed=fetchd.decode_cid(cid)
    if not parsed:return ''
    return bytes([parsed[1],len(parsed[2])])+parsed[2]

def main(routing_path,ipni_path):
    rows=[json.loads(x) for x in open(routing_path) if x.strip()]
    creates={r['mint']:r for r in rows if r.get('kind')=='create'}
    dht={r['mint']:r for r in rows if r.get('kind')=='dht_result'}
    idx={r['mint']:r for r in rows if r.get('kind')=='indexer_result'}
    pidx={r['mint']:r for r in rows if r.get('kind')=='pinata_indexer_result'}
    pages=[]
    try:
        for line in open(ipni_path):
            r=json.loads(line)
            if r.get('kind')=='page':pages.append(r)
    except FileNotFoundError:
        pass
    comparisons=[]
    for mint,c in creates.items():
        mh=mhhex(c['cid']).hex()
        hits=[p for p in pages if mh in (p.get('mh') or [])]
        hit=min(hits,key=lambda p:p['t']) if hits else None
        row={'mint':mint,'cid':c['cid'],'codec':fetchd.decode_cid(c['cid'])[0]}
        if hit:
            row['ipni_ms']=round((hit['t']-c['t'])*1000,2)
            row['ipni_page_size']=len(hit.get('mh') or [])
            row['ipni_pos']=(hit.get('mh') or []).index(mh)
        for label,source,key in (('dht',dht,'first_provider_ms'),('pinata_dht',dht,'pinata_ms'),('indexer',idx,'first_index_ms'),('pinata_indexer',pidx,'first_pinata_index_ms')):
            if mint in source and source[mint].get(key) is not None:
                row[label+'_ms']=source[mint][key]
        comparisons.append(row)
    out={
      'creates':len(creates),
      'skips':collections.Counter(r.get('reason') for r in rows if r.get('kind')=='measure_skip'),
      'dht_success':sum('first_provider_ms' in r for r in dht.values()),
      'pinata_dht_success':sum(r.get('pinata_ms') is not None for r in dht.values()),
      'indexer_success':sum('first_index_ms' in r for r in idx.values()),
      'pinata_indexer_success':sum('first_pinata_index_ms' in r for r in pidx.values()),
      'ipni_hits':sum('ipni_ms' in r for r in comparisons),
      'ipni_pre_event':sum(r.get('ipni_ms',0)<0 for r in comparisons),
      'ipni_post_event':sum(r.get('ipni_ms',1)>=0 and 'ipni_ms' in r for r in comparisons),
      'dht_ms':q([r['first_provider_ms'] for r in dht.values() if 'first_provider_ms' in r]),
      'pinata_dht_ms':q([r['pinata_ms'] for r in dht.values() if r.get('pinata_ms') is not None]),
      'indexer_ms':q([r['first_index_ms'] for r in idx.values() if 'first_index_ms' in r]),
      'pinata_indexer_ms':q([r['first_pinata_index_ms'] for r in pidx.values() if 'first_pinata_index_ms' in r]),
      'ipni_ms':q([r['ipni_ms'] for r in comparisons if 'ipni_ms' in r]),
      'dht_attempts':collections.Counter(r.get('attempts') for r in dht.values()),
      'indexer_attempts':collections.Counter(r.get('attempts') for r in idx.values()),
      'pinata_indexer_attempts':collections.Counter(r.get('attempts') for r in pidx.values()),
      'comparisons':comparisons,
    }
    for key in ('dht','pinata_dht','indexer','pinata_indexer'):
        deltas=[]
        for r in comparisons:
            if key+'_ms' in r and 'ipni_ms' in r:deltas.append(r[key+'_ms']-r['ipni_ms'])
        out[key+'_minus_ipni_ms']=q(deltas)
        out[key+'_before_ipni']=sum(x<0 for x in deltas)
    print(json.dumps(out,indent=2,sort_keys=True,default=dict))
if __name__=='__main__':main(sys.argv[1],sys.argv[2])
