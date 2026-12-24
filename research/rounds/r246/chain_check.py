"""Check public Solana blockTime and create binding for R246 pre-event hits."""
import json,sys,time
import requests

RPC='https://api.mainnet-beta.solana.com'
ALPHABET='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'

def b58decode(text):
    n=0
    for ch in text:n=n*58+ALPHABET.index(ch)
    data=n.to_bytes((n.bit_length()+7)//8,'big') if n else b''
    return b'\0'*(len(text)-len(text.lstrip('1')))+data

def transaction(sig,mint='',cid=''):
    payload={'jsonrpc':'2.0','id':1,'method':'getTransaction','params':[sig,{'encoding':'json','commitment':'confirmed','maxSupportedTransactionVersion':1}]}
    r=None
    for attempt in range(3):
        r=requests.post(RPC,json=payload,timeout=8,headers={'User-Agent':'ipfs-accelerator-lab/1'})
        if r.status_code!=429:break
        time.sleep(1.5*(attempt+1))
    if r.status_code!=200:return {'error':'http_'+str(r.status_code)}
    obj=r.json()
    if obj.get('error'):return {'error':str(obj['error'])[:120]}
    result=obj.get('result') or {}
    out={'blockTime':result.get('blockTime'),'slot':result.get('slot')}
    try:
        message=(result.get('transaction') or {}).get('message') or {}
        keys=message.get('accountKeys') or []
        keys=[x.get('pubkey') if isinstance(x,dict) else x for x in keys]
        out['chain_mint_match']=bool(mint and mint in keys)
        needle=cid.encode()
        found=False
        for ins in message.get('instructions') or []:
            data=ins.get('data') or ''
            try:raw=b58decode(data)
            except Exception:continue
            if needle and needle in raw:
                found=True;break
        out['chain_cid_match']=found
    except Exception as e:
        out['chain_parse_error']=type(e).__name__
    return out

def interesting(row):
    return row.get('signature') and (row.get('entry_before_scan') or row.get('entry_before_publish') or row.get('metadata_ready_before') or row.get('image_ready_before'))

def main(analysis_path,outpath):
    data=json.load(open(analysis_path))
    rows=[]
    for row in data.get('correlated') or []:
        if not interesting(row):continue
        tx=transaction(row['signature'],row.get('mint',''),row.get('cid',''))
        out=dict(row);out.update(tx)
        if isinstance(tx.get('blockTime'),int):
            bt=tx['blockTime']
            out['event_after_block_ms']=round((row['t']-bt)*1000,2)
            if row.get('metadata_validated_t'):
                out['metadata_before_block_ms']=round((bt-row['metadata_validated_t'])*1000,2)
            if row.get('image_done_t'):
                out['image_before_block_ms']=round((bt-row['image_done_t'])*1000,2)
            if row.get('entry_publish_delta_ms') is not None:
                out['entry_publish_before_block_ms']=round((bt-(row['t']+row['entry_publish_delta_ms']/1000))*1000,2)
        rows.append(out)
        time.sleep(.55)
    result={'checked':len(rows),'rows':rows}
    open(outpath,'w').write(json.dumps(result,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n')
    print(json.dumps({'checked':len(rows)},sort_keys=True))
if __name__=='__main__':main(sys.argv[1],sys.argv[2])
