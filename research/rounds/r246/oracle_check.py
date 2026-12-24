"""Posthoc oracle for R246 entries-visible events.

For create-event metadata that appeared in scanned entries before the event,
validate the exact metadata block, resolve its image CID, check whether that
image multihash was also visible, and measure current bounded retrieval. This is
an upper-bound oracle: it does not prove the same fetch would have completed
before the event.
"""
import json,os,sys,time
import requests

ROOT=os.path.abspath(os.path.join(os.path.dirname(__file__),'../../..'))
sys.path.insert(0,os.path.join(ROOT,'research/rounds/r246'))
sys.path.insert(0,os.path.join(ROOT,'research/rounds/r129'))
sys.path.insert(0,os.path.join(ROOT,'services/field'))
sys.path.insert(0,os.path.join(ROOT,'services/fetchd/src'))
import fetchd,multichain_shadow as m,probe

GATEWAY='https://gateway-v3.pinata.cloud'

def load_rows(path):
    return [json.loads(line) for line in open(path)]

def entry_index(rows):
    entries={}
    for r in rows:
        if r.get('kind')!='scan_page':continue
        for i,mh in enumerate(r.get('mh') or []):
            entries.setdefault(mh,{'scan_t':r['t'],'ad':r.get('ad'),'page':r.get('page'),'index':i,'n':r.get('n'),'last_modified':r.get('last_modified','')})
    return entries

def fetch_block(cid,max_bytes=65536):
    r=requests.get(GATEWAY+'/ipfs/'+cid+'?format=raw',stream=True,timeout=(2,5),
                   headers={'Accept':'application/vnd.ipld.raw','User-Agent':'ipfs-accelerator-lab/1'})
    data=b''
    if r.status_code in (200,206):
        r.raw.decode_content=True;data=r.raw.read(max_bytes+1)
    status=r.status_code;r.close()
    if len(data)>max_bytes:return {'status':status,'error':'too_large'}
    return {'status':status,'data':data,'verified':bool(data) and fetchd.verify_block(fetchd.decode_cid(cid),data)}

def check(row,entries,api):
    out={'mint':row.get('mint'),'cid':row.get('cid'),'mh':row.get('mh'),'event_t':row.get('t'),
         'signature':row.get('signature'),'entry_before_scan':row.get('entry_before_scan'),
         'entry_before_publish':row.get('entry_before_publish')}
    got=fetch_block(row['cid'])
    out['metadata_status']=got.get('status')
    if got.get('error'):out['metadata_error']=got['error']
    out['metadata_verified']=bool(got.get('verified'))
    if not got.get('verified'):return out
    kind,image=probe.classify(got['data'])
    out['content_kind']=kind
    out['image']=image
    if not image:return out
    image_mh=m.multihash_key(image)
    out['image_mh']=image_mh
    ie=entries.get(image_mh)
    if ie:
        out['image_entry_scan_delta_ms']=round((ie['scan_t']-row['t'])*1000,2)
        out['image_entry_before_scan']=ie['scan_t']<row['t']
    try:
        result=m.image_one({'meta_mh':row['mh'],'metadata_cid':row['cid'],'image':image,'probe_t':row['t']},api)
        out['image_complete']=bool(result.get('complete'))
        out['image_bytes']=result.get('bytes')
        out['image_ms']=result.get('ms')
        if result.get('error'):out['image_error']=result['error']
    except Exception as e:
        out['image_error']='oracle_'+type(e).__name__
    return out

def interesting(row):
    return row.get('entry_before_scan') or row.get('entry_before_publish')

def selected_rows(correlated):
    return [row for row in correlated or [] if interesting(row)]

def main(raw_path,analysis_path,outpath):
    rows=load_rows(raw_path);entries=entry_index(rows);analysis=json.load(open(analysis_path))
    name='r246-oracle-'+str(os.getpid());api=None
    try:
        api=m.start_node(name)
        checked=[]
        for row in selected_rows(analysis.get('correlated')):
            checked.append(check(row,entries,api))
            time.sleep(.2)
    finally:
        if api:m.run_cmd('docker','rm','-f',name)
    result={
      'checked':len(checked),
      'metadata_verified':sum(1 for r in checked if r.get('metadata_verified')),
      'token_ipfs':sum(1 for r in checked if r.get('content_kind') in ('raw_token_ipfs','pb_token_ipfs')),
      'image_complete_now':sum(1 for r in checked if r.get('image_complete')),
      'image_entry_before_scan':sum(1 for r in checked if r.get('image_entry_before_scan')),
      'rows':checked,
    }
    open(outpath,'w').write(json.dumps(result,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n')
    print(json.dumps({k:v for k,v in result.items() if k!='rows'},sort_keys=True))
if __name__=='__main__':main(sys.argv[1],sys.argv[2],sys.argv[3])
