"""Cold-node single-peer latency baseline for stable public metadata CIDs."""
import json,os,subprocess,sys,time,urllib.request
sys.path.insert(0,'services/fetchd/src')
import fetchd
IMAGE='ipfs/kubo:v0.39.0'
PEERS={
 'pinata':'/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4',
 'wn6':'/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ',
}
def wait(api):
 for _ in range(60):
  try:urllib.request.urlopen(urllib.request.Request(api+'/api/v0/id',data=b''),timeout=.5);return
  except Exception:time.sleep(.15)
 raise RuntimeError('node not ready')
def node(name,port):
 subprocess.run(['docker','rm','-f',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
 subprocess.run(['docker','run','-d','--rm','--name',name,'-p',f'127.0.0.1:{port}:5001',IMAGE],check=True,stdout=subprocess.DEVNULL)
 api=f'http://127.0.0.1:{port}';wait(api);return api
def main():
 os.makedirs('runs/r244',exist_ok=True)
 source=sys.argv[1] if len(sys.argv)>1 else 'runs/r244/live-race.jsonl'
 rows=[];procs=[]
 try:
  engines={}
  for i,(label,multiaddr) in enumerate(PEERS.items()):
   api=node('r244-ab-'+label,45601+i)
   sock=f'/tmp/r244-ab-{label}.sock'
   try:os.unlink(sock)
   except FileNotFoundError:pass
   log=open(f'runs/r244/peer-ab-{label}.log','w')
   p=subprocess.Popen(['bin/acceleratord','-socket',sock,'-kubo',api,'-peers',multiaddr],stdout=log,stderr=subprocess.STDOUT)
   procs.append(p)
   engines[label]=(api,sock)
  time.sleep(8)
  cids=[];seen=set()
  for line in open(source):
   r=json.loads(line)
   if r.get('kind')=='measure_start' and r['cid'] not in seen:
    seen.add(r['cid']);cids.append(r['cid'])
   if len(cids)>=12:break
  for cid in cids:
   row={'cid':cid}
   for label,(api,sock) in engines.items():
    t=time.monotonic()
    try:
     w=fetchd.direct_warm(sock,api,cid,fetchd.MAX_META_BYTES,4,'solana')
     row[label]={'ok':True,'ms':round((time.monotonic()-t)*1000,2),'peer':w.winner}
    except Exception as e:row[label]={'ok':False,'ms':round((time.monotonic()-t)*1000,2),'error':str(e) or type(e).__name__}
   rows.append(row)
   print(json.dumps(row),flush=True)
 finally:
  for p in procs:
   if p.poll() is None:p.terminate()
  for label in PEERS:subprocess.run(['docker','rm','-f','r244-ab-'+label],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
 with open('runs/r244/peer-ab.jsonl','w') as f:
  for r in rows:f.write(json.dumps(r,separators=(',',':'))+'\n')
if __name__=='__main__':main()
