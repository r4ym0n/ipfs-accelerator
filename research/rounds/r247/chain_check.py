"""Check public Solana blockTime and mint/CID binding for R247 pre-event hits."""
import json,os,sys,time

ROOT=os.path.abspath(os.path.join(os.path.dirname(__file__),'../../..'))
sys.path.insert(0,os.path.join(ROOT,'research/rounds/r246'))
from chain_check import transaction

def interesting(row):
    return row.get('signature') and (row.get('entry_before_scan') or row.get('entry_before_publish') or row.get('shadow_metadata_ready_before') or row.get('shadow_image_ready_before'))

def main(analysis_path,outpath):
    data=json.load(open(analysis_path));rows=[]
    for row in data.get('correlated') or []:
        if not interesting(row):continue
        tx=transaction(row['signature'],row.get('mint',''),row.get('cid',''))
        out=dict(row);out.update(tx)
        bt=tx.get('blockTime')
        if isinstance(bt,int):
            out['event_after_block_ms']=round((row['t']-bt)*1000,2)
            if row.get('shadow_metadata_done_t'):
                out['shadow_metadata_before_block_ms']=round((bt-row['shadow_metadata_done_t'])*1000,2)
            if row.get('shadow_image_done_t'):
                out['shadow_image_before_block_ms']=round((bt-row['shadow_image_done_t'])*1000,2)
        rows.append(out)
        time.sleep(.55)
    result={'checked':len(rows),'rows':rows}
    open(outpath,'w').write(json.dumps(result,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n')
    print(json.dumps({'checked':len(rows)},sort_keys=True))
if __name__=='__main__':main(sys.argv[1],sys.argv[2])
