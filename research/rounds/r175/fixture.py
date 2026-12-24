import hashlib, json, sys, time, http.client
import pilot

def digest(s):
    return hashlib.sha256(s.encode()).hexdigest()[:24]

def lookup(k, block):
    con = http.client.HTTPSConnection('bsc-dataseed.bnbchain.org', timeout=6)
    params = dict(address=pilot.PORTAL, topics=[pilot.TOPIC], fromBlock=hex(block), toBlock=hex(block))
    try:
        con.request('POST','/',json.dumps(dict(jsonrpc='2.0', id=1, method='eth_getBlockReceipts', params=[hex(block)])),
                    {'Content-Type':'application/json','User-Agent':'ipfs-accelerator-lab/0.2'})
        r = con.getresponse()
        if r.status in (403,401,429):
            sys.exit(r.status)
        data=json.loads(r.read())
        if 'error' in data:sys.exit(str(data['error'].get('code')))
        for e in (log for r in data['result'] for log in r['logs'] if log['address'].lower()==pilot.PORTAL.lower() and log['topics'][:1]==[pilot.TOPIC]):
            _,token,c = pilot.decode(e)
            if digest(e['blockHash']+':'+e['logIndex']+token)==k:
                return c
    finally:
        con.close()

if __name__=='__main__':
    records = {}
    for line in open('runs/r174/events.jsonl'):
        x=json.loads(line)
        if x['kind']=='result' and x.get('available') is not None:
            records[digest(x['key']+x['token'])]=x
    for k,b,g in json.load(open(sys.argv[1])):
        x=records[k]
        try:
            c=lookup(k,b)
            if c:
                print(json.dumps([g,c,x['ref'],x['image']['sha']]),flush=True)
            else:
                print('missing',k,file=sys.stderr)
        except Exception as exc:
            print(type(exc).__name__,file=sys.stderr)
        time.sleep(.3)
