"""Summarize full-page entry probe classifications."""
import json,sys,collections,statistics

def q(xs):
    xs=sorted(xs)
    if not xs:return None
    def pct(p):return xs[min(len(xs)-1,int((len(xs)-1)*p))]
    return {'n':len(xs),'p50':round(pct(.5),2),'p90':round(pct(.9),2),'max':round(xs[-1],2)}

def main(path):
    rows=[json.loads(x) for x in open(path)]
    probes=[r for r in rows if 'mh' in r and r.get('kind')!='entry']
    entries=[r for r in rows if r.get('kind')=='entry']
    pages=collections.defaultdict(list)
    for r in entries:pages[(r['page_index'],r['page'])].append(r)
    meta_pages=[]
    for key,rs in pages.items():
        ms=[r for r in rs if r.get('block_kind') in ('raw_token_ipfs','pb_token_ipfs')]
        if ms:meta_pages.append((key,ms,rs))
    out={
      'probed_unique':len(probes),
      'classification':collections.Counter(r.get('block_kind') or r.get('kind','missing') for r in probes),
      'verified':sum(bool(r.get('verified')) for r in probes),
      'status':collections.Counter(str(r.get('status')) for r in probes),
      'probe_ms':q([r['ms'] for r in probes if 'ms' in r]),
      'pages':len(pages),
      'entries':len(entries),
      'pages_with_token_metadata':len(meta_pages),
      'token_metadata_blocks':sum(len(x[1]) for x in meta_pages),
      'metadata_positions':[(r['pos'],r['page_size'],r['block_kind']) for _,ms,_ in meta_pages for r in ms],
    }
    for k in (1,2,3):
        out[f'first_{k}_recall']=sum(any(r['pos']<k for r in ms) for _,ms,_ in meta_pages)
        out[f'last_{k}_recall']=sum(any(r['pos']>=r['page_size']-k for r in ms) for _,ms,_ in meta_pages)
    print(json.dumps(out,indent=2,sort_keys=True,default=list))
if __name__=='__main__':main(sys.argv[1])
