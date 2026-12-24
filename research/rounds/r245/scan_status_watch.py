"""Watch cid.contact scan status and decode newly processed Pinata IPNI ads.

This observes all advertisement chains surfaced by the indexer, unlike following one
public /head chain in the S3 bucket.
"""
import base64,concurrent.futures,json,re,sys,threading,time,urllib.request
import requests
sys.path.insert(0,'services/fetchd/src')
import fetchd

PROVIDER='Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4'
STATUS='https://cid.contact/sync/status/'+PROVIDER
HOST='https://production-epr-ipfs-ads.s3.us-east-1.amazonaws.com/'
LOCK=threading.Lock()
OUT=None

def emit(row):
    with LOCK:
        OUT.write(json.dumps(row,sort_keys=True,separators=(',',':'))+'\n');OUT.flush()

def decode_context(ad):
    raw=(ad.get('ContextID') or {}).get('/',{}).get('bytes','')
    if not raw:return ''
    try:return base64.b64decode(raw+'===').decode('utf-8','replace')
    except Exception:return ''

def get_json(session,key):
    if not re.fullmatch('baguqeera[a-z2-7]{52}',key):raise ValueError('link')
    r=session.get(HOST+key,timeout=5)
    r.raise_for_status()
    data=r.content
    if len(data)>1048576 or not fetchd.verify_block(fetchd.decode_cid(key),data):raise ValueError('object')
    return json.loads(data),r.headers.get('Last-Modified','')

def scan_ad(key,seen_at,source):
    session=requests.Session();session.headers.update({'User-Agent':'ipfs-accelerator-lab/1'})
    try:
        ad,lastmod=get_json(session,key)
        ctx=decode_context(ad)
        entry_key=(ad.get('Entries') or {}).get('/','')
        row={'kind':'scan_ad','t':seen_at,'ad':key,'source':source,'provider':ad.get('Provider'),
             'context':ctx,'context_entry':ctx.startswith('baguqeera'),'last_modified':lastmod,
             'entries':entry_key,'prev':bool(ad.get('PreviousID')),'remove':bool(ad.get('IsRm'))}
        emit(row)
        for page_no in range(8):
            if not entry_key:return
            page,plm=get_json(session,entry_key)
            hashes=[base64.b64decode(x['/']['bytes']+'===').hex() for x in page.get('Entries') or []]
            emit({'kind':'scan_page','t':time.time(),'ad':key,'entries':entry_key,'page':page_no,
                  'n':len(hashes),'mh':hashes,'last_modified':plm})
            entry_key=(page.get('Next') or {}).get('/')
    except Exception as e:
        emit({'kind':'scan_ad_error','t':seen_at,'ad':key,'error':type(e).__name__,'detail':str(e)[:100]})

def collect(obj):
    found=[]
    processing=obj.get('Processing') or {}
    if processing.get('CurrentAd'):
        found.append((processing['CurrentAd'],'processing',processing.get('StartTime'),processing.get('EndTime')))
    for section in ('ScanHistory','ProcessingHistory'):
        for hist in obj.get(section) or []:
            for field in ('HeadAd','CurrentAd'):
                if hist.get(field):found.append((hist[field],section+'.'+field,hist.get('StartTime'),hist.get('EndTime')))
    return found

def main(seconds,outpath,interval=1.0):
    global OUT
    session=requests.Session();session.headers.update({'User-Agent':'ipfs-accelerator-lab/1'})
    seen=set();pool=concurrent.futures.ThreadPoolExecutor(max_workers=5)
    end=time.monotonic()+seconds
    with open(outpath,'w') as out:
        OUT=out
        emit({'kind':'start','t':time.time(),'seconds':seconds})
        while time.monotonic()<end:
            try:
                r=session.get(STATUS,timeout=4)
                if r.status_code!=200:
                    emit({'kind':'status_error','t':time.time(),'error':'http_'+str(r.status_code),'detail':r.text[:100]})
                    time.sleep(max(10,interval*10) if r.status_code==429 else interval)
                    continue
                obj=r.json()
                for key,source,start,end_time in collect(obj):
                    if key in seen:continue
                    seen.add(key)
                    pool.submit(scan_ad,key,time.time(),source)
            except Exception as e:
                emit({'kind':'status_error','t':time.time(),'error':type(e).__name__,'detail':str(e)[:100]})
            time.sleep(interval)
        pool.shutdown(wait=True,cancel_futures=False)
        emit({'kind':'end','t':time.time(),'ads':len(seen)})
if __name__=='__main__':
    main(int(sys.argv[1]) if len(sys.argv)>1 else 300,sys.argv[2] if len(sys.argv)>2 else 'runs/r245/scan-status.jsonl',float(sys.argv[3]) if len(sys.argv)>3 else 1.0)
