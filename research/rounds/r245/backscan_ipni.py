"""Backward-scan Pinata's public IPNI advertisement chain for target multihashes."""
import base64,datetime,json,re,sys,time,urllib.request
import requests
sys.path.insert(0,'services/fetchd/src')
import fetchd

HOST='https://production-epr-ipfs-ads.s3.us-east-1.amazonaws.com/'
PEER='Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4'

SESSION=requests.Session();SESSION.headers.update({'User-Agent':'ipfs-accelerator-lab/1'})

def get(key):
    if key!='head' and not re.fullmatch('baguqeera[a-z2-7]{52}',key):
        raise ValueError('link')
    r=SESSION.get(HOST+key,timeout=6)
    r.raise_for_status();data=r.content[:1048577]
    if len(data)>1048576:
        raise ValueError('size')
    if key!='head' and not fetchd.verify_block(fetchd.decode_cid(key),data):
        raise ValueError('cid')
    return json.loads(data)

def entry_pages(key):
    for page in range(8):
        obj=get(key)
        hashes=[base64.b64decode(x['/']['bytes']+'===').hex() for x in obj['Entries']]
        yield page,hashes
        nxt=(obj.get('Next') or {}).get('/')
        if not nxt:return
        key=nxt

def sync_status(ad):
    url='https://cid.contact/sync/status/ad/'+ad
    req=urllib.request.Request(url,headers={'Accept':'application/json','User-Agent':'ipfs-accelerator-lab/1'})
    try:
        with urllib.request.urlopen(req,timeout=5) as r:
            return json.loads(r.read(4096))
    except Exception as e:
        return {'error':type(e).__name__}

def mhhex(cid):
    parsed=fetchd.decode_cid(cid)
    return (bytes([parsed[1],len(parsed[2])])+parsed[2]).hex() if parsed else ''

def main(cids_path,out_path,max_ads=360,start_key=''):
    cids=[]
    for line in open(cids_path):
        row=json.loads(line)
        if row.get('kind')=='create':cids.append((row['mint'],row['cid'],row['t']))
    targets={mhhex(cid):(mint,cid,t) for mint,cid,t in cids}
    targets.pop('',None)
    if start_key:key=start_key
    else:key=get('head')['head']['/']
    hits=[];errors=[];ads=0;entries_pages_count=0
    start_time=time.time()
    for depth in range(max_ads):
        try:
            ad=get(key);ads+=1
            if ad.get('Provider')!=PEER:
                errors.append({'ad':key,'error':'provider'});break
            entry_key=ad['Entries']['/']
            for page,hashes in entry_pages(entry_key):
                entries_pages_count+=1
                found=targets.keys()&set(hashes)
                for mh in found:
                    mint,cid,event_t=targets[mh]
                    hits.append({'mint':mint,'cid':cid,'event_t':event_t,'mh':mh,'ad':key,'entries':entry_key,
                                 'page':page,'pos':hashes.index(mh),'page_size':len(hashes),'depth':depth})
            key=(ad.get('PreviousID') or {}).get('/')
            if not key:break
        except Exception as e:
            errors.append({'ad':key,'error':type(e).__name__,'detail':str(e)[:80]})
            break
    status={ad:sync_status(ad) for ad in sorted({x['ad'] for x in hits})}
    for hit in hits:
        st=status.get(hit['ad'],{})
        hit['sync_state']=st.get('State')
        hit['indexed_time']=st.get('IndexedTime')
        hit['sync_error']=st.get('error')
        if st.get('IndexedTime'):
            txt=st['IndexedTime'].replace('Z','+00:00')
            if '.' in txt:
                head,tail=txt.split('.',1);frac,zone=(tail.split('+',1)+[''])[:2] if '+' in tail else tail.split('-',1)
                frac=(frac+'000000')[:6]
                txt=head+'.'+frac+(('+'+zone) if zone else '')
            dt=datetime.datetime.fromisoformat(txt).timestamp()
            hit['indexed_epoch']=dt
            hit['event_minus_indexed_ms']=round((hit['event_t']-dt)*1000,2)
    out={'started':start_time,'finished':time.time(),'targets':len(targets),'ads_scanned':ads,'entry_pages':entries_pages_count,
         'max_ads':max_ads,'hits':hits,'errors':errors,'hit_count':len(hits),'target_hits':len({x['mint'] for x in hits})}
    with open(out_path,'w') as f:
        json.dump(out,f,indent=2,sort_keys=True)
    print(json.dumps({k:out[k] for k in ('targets','ads_scanned','entry_pages','hits','hit_count','target_hits') if k in out},sort_keys=True))
if __name__=='__main__':
    main(sys.argv[1],sys.argv[2],int(sys.argv[3]) if len(sys.argv)>3 else 360,sys.argv[4] if len(sys.argv)>4 else '')
